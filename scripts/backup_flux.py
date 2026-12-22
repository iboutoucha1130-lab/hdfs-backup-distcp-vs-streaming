#!/usr/bin/env python3
"""
Sauvegarde par flux multi-threadee et recursive de HDFS vers stockage externe.
Reproduit le principe Bacula bpipe + Catalog (Faria et al., CLOSER 2018).
Lit les flux en continu via WebHDFS (sans demarrer une JVM par fichier).
"""
import gzip
import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

SRC = 'hdfs://nn-prod:8020/data/logs'
WEBHDFS_BASE = 'http://nn-prod:9870/webhdfs/v1'
STORE = '/stockage'
CATALOG_PATH = os.path.join(STORE, 'catalog.json')
LAST_BKP_PATH = os.path.join(STORE, 'derniere_sauvegarde.txt')

mode = sys.argv[1] if len(sys.argv) > 1 and not sys.argv[1].startswith('--') else 'full'
nb_flux = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdigit() else 4
compress = '--compress' in sys.argv

HDFS_ENV = os.environ.copy()
HDFS_ENV['HADOOP_CLIENT_OPTS'] = '-Xmx256m'


def load_catalog():
    if os.path.exists(CATALOG_PATH):
        with open(CATALOG_PATH, 'r', encoding='utf-8') as f:
            return json.load(f)
    return {"files": {}, "backups": []}


def save_catalog(catalog):
    with open(CATALOG_PATH, 'w', encoding='utf-8') as f:
        json.dump(catalog, f, indent=2)


def list_hdfs_recursive(root_uri):
    res = subprocess.run(
        ['hdfs', 'dfs', '-ls', '-R', root_uri],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
        env=HDFS_ENV,
        check=True
    )
    entries = {}
    prefix = root_uri.rstrip('/') + '/'
    for line in res.stdout.splitlines():
        if not line.startswith('-'):
            continue
        parts = line.split(None, 7)
        if len(parts) < 8:
            continue
        size = int(parts[4])
        mtime = f"{parts[5]} {parts[6]}"
        full_path = parts[7].strip()
        rel_path = full_path[len(prefix):] if full_path.startswith(prefix) else full_path
        hdfs_path = '/' + full_path.split('://', 1)[1].split('/', 1)[1]
        entries[rel_path] = {
            'size': size,
            'mtime': mtime,
            'perms': parts[0],
            'owner': parts[2],
            'group': parts[3],
            'url': full_path,
            'hdfs_path': hdfs_path
        }
    return entries


def open_output(path, use_gzip):
    return gzip.open(path, 'wb', compresslevel=6) if use_gzip else open(path, 'wb')


def stream_copy_file(task):
    rel_path, meta, dest_root, use_gzip = task
    out_path = os.path.join(dest_root, rel_path + ('.gz' if use_gzip else ''))
    os.makedirs(os.path.dirname(out_path), exist_ok=True)

    bytes_read = 0
    encoded_path = urllib.parse.quote(meta['hdfs_path'], safe='/')
    stream_url = f"{WEBHDFS_BASE}{encoded_path}?op=OPEN"

    try:
        with urllib.request.urlopen(stream_url, timeout=60) as resp, open_output(out_path, use_gzip) as out_f:
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                bytes_read += len(chunk)
                out_f.write(chunk)
    except Exception:
        bytes_read = 0
        proc = subprocess.Popen(
            ['hdfs', 'dfs', '-cat', meta['url']],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=HDFS_ENV
        )
        with open_output(out_path, use_gzip) as out_f:
            while True:
                chunk = proc.stdout.read(65536)
                if not chunk:
                    break
                bytes_read += len(chunk)
                out_f.write(chunk)
        rc = proc.wait()
        if rc != 0:
            err = proc.stderr.read().decode('utf-8', errors='replace')
            raise RuntimeError(f"Echec lecture flux sur {meta['url']}: {err}")

    written_size = os.path.getsize(out_path)
    return rel_path, meta, out_path, bytes_read, written_size


def main():
    os.makedirs(STORE, exist_ok=True)
    catalog = load_catalog()
    t0 = time.time()

    entries = list_hdfs_recursive(SRC)
    t_list = time.time() - t0
    print(f"Listing termine en {t_list:.1f}s ({len(entries)} fichiers trouves)", flush=True)

    tag = f"{mode}{'_gz' if compress else ''}_{time.strftime('%Y%m%d_%H%M%S')}"
    dest_root = os.path.join(STORE, tag)
    os.makedirs(dest_root, exist_ok=True)

    to_copy = []
    skipped = 0
    for rel_path, meta in entries.items():
        prev = catalog["files"].get(rel_path)
        if mode == 'diff' and prev and prev['size'] == meta['size'] and prev['mtime'] == meta['mtime']:
            skipped += 1
            continue
        to_copy.append((rel_path, meta, dest_root, compress))

    total_read = 0
    total_written = 0
    done = 0
    total_tasks = len(to_copy)
    with ThreadPoolExecutor(max_workers=nb_flux) as pool:
        futures = [pool.submit(stream_copy_file, task) for task in to_copy]
        for future in as_completed(futures):
            rel_path, meta, out_path, b_read, b_written = future.result()
            total_read += b_read
            total_written += b_written
            done += 1
            if done % 250 == 0 or done == total_tasks:
                print(f"Progression: {done}/{total_tasks} fichiers ({total_read / (1024 * 1024):.1f} Mo lus)", flush=True)
            catalog["files"][rel_path] = {
                'size': meta['size'],
                'mtime': meta['mtime'],
                'perms': meta['perms'],
                'owner': meta['owner'],
                'group': meta['group'],
                'backup_tag': tag,
                'local_path': out_path,
                'compressed': compress
            }

    elapsed = time.time() - t0
    throughput_mb = (total_read / (1024 * 1024)) / elapsed if elapsed > 0 else 0.0

    summary = {
        'tag': tag,
        'mode': mode,
        'threads': nb_flux,
        'compressed': compress,
        'timestamp': time.strftime('%Y-%m-%d %H:%M:%S'),
        'files_scanned': len(entries),
        'files_copied': len(to_copy),
        'files_skipped': skipped,
        'bytes_read': total_read,
        'bytes_written': total_written,
        'list_seconds': round(t_list, 2),
        'duration_seconds': round(elapsed, 2),
        'throughput_MBps': round(throughput_mb, 2)
    }
    catalog["backups"].append(summary)
    save_catalog(catalog)

    with open(LAST_BKP_PATH, 'w', encoding='utf-8') as f:
        for k, v in summary.items():
            f.write(f"{k}={v}\n")

    print("=== Resume Sauvegarde par Flux ===")
    for k, v in summary.items():
        print(f"{k}: {v}")


if __name__ == '__main__':
    main()