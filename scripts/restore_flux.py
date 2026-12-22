#!/usr/bin/env python3
"""
Restauration multi-threadee par flux depuis /stockage vers HDFS (PROD).
Rejoue chronologiquement les sauvegardes du catalogue (full puis diff)
avec decompression Gzip a la volee et injection directe via WebHDFS.
Usage: python3 restore_flux.py [tag_sauvegarde_max] [--target hdfs://nn-prod:8020/data/logs]
"""
import gzip
import http.client
import json
import os
import subprocess
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed

STORE = '/stockage'
CATALOG_PATH = os.path.join(STORE, 'catalog.json')
DEFAULT_TARGET = 'hdfs://nn-prod:8020/data/logs'
NB_FLUX = 4

HDFS_ENV = os.environ.copy()
HDFS_ENV['HADOOP_CLIENT_OPTS'] = '-Xmx256m'


def parse_args():
    max_tag = None
    target = DEFAULT_TARGET
    args = sys.argv[1:]
    i = 0
    while i < len(args):
        if args[i] == '--target' and i + 1 < len(args):
            target = args[i + 1]
            i += 2
        elif not args[i].startswith('--') and max_tag is None:
            max_tag = args[i]
            i += 1
        else:
            i += 1
    return max_tag, target


def perms_to_octal(perm_str):
    if not perm_str or len(perm_str) < 10:
        return '644'
    val = 0
    for idx, ch in enumerate(perm_str[1:10]):
        if ch != '-':
            val |= 1 << (8 - idx)
    return format(val, 'o')


def open_source_stream(local_path, is_compressed):
    if is_compressed or local_path.endswith('.gz'):
        return gzip.open(local_path, 'rb')
    return open(local_path, 'rb')


def restore_one_file(task):
    rel_path, meta, target_hdfs_base = task
    local_path = meta['local_path']
    is_compressed = meta.get('compressed', False)
    expected_size = int(meta['size'])
    perm_oct = perms_to_octal(meta.get('perms', '-rw-r--r--'))
    hdfs_rel_path = f"{target_hdfs_base.rstrip('/')}/{rel_path}"
    encoded_path = urllib.parse.quote(hdfs_rel_path, safe='/')

    bytes_sent = 0
    try:
        conn = http.client.HTTPConnection('nn-prod', 9870, timeout=60)
        query = urllib.parse.urlencode({
            'op': 'CREATE',
            'user.name': 'root',
            'overwrite': 'true',
            'permission': perm_oct
        })
        conn.request('PUT', f"/webhdfs/v1{encoded_path}?{query}", headers={'Content-Length': '0'})
        resp = conn.getresponse()
        resp.read()
        loc = resp.getheader('Location')
        conn.close()

        if resp.status != 307 or not loc:
            raise RuntimeError(f"HTTP {resp.status} sur CREATE {hdfs_rel_path}")

        u = urllib.parse.urlsplit(loc)
        dn_conn = http.client.HTTPConnection(u.hostname, u.port or 9864, timeout=120)
        dn_target = u.path + ('?' + u.query if u.query else '')
        dn_conn.request(
            'PUT',
            dn_target,
            headers={
                'Content-Length': str(expected_size),
                'Content-Type': 'application/octet-stream'
            }
        )
        with open_source_stream(local_path, is_compressed) as src_f:
            while True:
                chunk = src_f.read(65536)
                if not chunk:
                    break
                dn_conn.send(chunk)
                bytes_sent += len(chunk)

        dn_resp = dn_conn.getresponse()
        dn_resp.read()
        dn_conn.close()
        if dn_resp.status not in (200, 201) or bytes_sent != expected_size:
            raise RuntimeError(f"DataNode HTTP {dn_resp.status}, envoyes={bytes_sent}/{expected_size}")
    except Exception:
        bytes_sent = 0
        full_uri = f"hdfs://nn-prod:8020{hdfs_rel_path}"
        parent_uri = os.path.dirname(full_uri)
        subprocess.run(['hdfs', 'dfs', '-mkdir', '-p', parent_uri], env=HDFS_ENV, check=True)
        proc = subprocess.Popen(
            ['hdfs', 'dfs', '-put', '-f', '-', full_uri],
            stdin=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=HDFS_ENV
        )
        with open_source_stream(local_path, is_compressed) as src_f:
            while True:
                chunk = src_f.read(65536)
                if not chunk:
                    break
                proc.stdin.write(chunk)
                bytes_sent += len(chunk)
        proc.stdin.close()
        rc = proc.wait()
        if rc != 0:
            err = proc.stderr.read().decode('utf-8', errors='replace')
            raise RuntimeError(f"Echec hdfs -put sur {full_uri}: {err}")

    return bytes_sent


def main():
    max_tag, target_uri = parse_args()
    with open(CATALOG_PATH, 'r', encoding='utf-8') as f:
        catalog = json.load(f)

    backups = catalog.get('backups', [])
    if max_tag:
        backups = [b for b in backups if b['tag'] <= max_tag]

    # Rejeu chronologique : la sauvegarde la plus recente l'emporte pour chaque fichier
    plan = {}
    for b in backups:
        b_dir = os.path.join(STORE, b['tag'])
        is_gz = b.get('compressed', False)
        for root, _, files in os.walk(b_dir):
            for fname in files:
                local_path = os.path.join(root, fname)
                rel = os.path.relpath(local_path, b_dir).replace('\\', '/')
                if is_gz and rel.endswith('.gz'):
                    rel = rel[:-3]
                cat_meta = catalog['files'].get(rel, {})
                orig_size = cat_meta.get('size') if cat_meta.get('local_path') == local_path else None
                if orig_size is None:
                    if is_gz:
                        with gzip.open(local_path, 'rb') as gf:
                            orig_size = sum(len(c) for c in iter(lambda: gf.read(65536), b''))
                    else:
                        orig_size = os.path.getsize(local_path)
                plan[rel] = {
                    'local_path': local_path,
                    'compressed': is_gz,
                    'size': orig_size,
                    'perms': cat_meta.get('perms', '-rw-r--r--')
                }

    target_hdfs_base = '/' + target_uri.split('://', 1)[1].split('/', 1)[1]
    subprocess.run(['hdfs', 'dfs', '-mkdir', '-p', target_uri], env=HDFS_ENV, check=True)

    tasks = [(rel, meta, target_hdfs_base) for rel, meta in sorted(plan.items())]
    total_tasks = len(tasks)
    total_bytes = 0
    done = 0
    t0 = time.time()

    with ThreadPoolExecutor(max_workers=NB_FLUX) as pool:
        futures = [pool.submit(restore_one_file, task) for task in tasks]
        for future in as_completed(futures):
            total_bytes += future.result()
            done += 1
            if done % 500 == 0 or done == total_tasks:
                print(f"Progression restauration: {done}/{total_tasks} fichiers ({total_bytes / (1024 * 1024):.1f} Mo)", flush=True)

    elapsed = time.time() - t0
    throughput = (total_bytes / (1024 * 1024)) / elapsed if elapsed > 0 else 0.0

    print("=== Resume Restauration par Flux ===")
    print(f"Sauvegardes rejouees : {len(backups)}")
    print(f"Fichiers restaures : {total_tasks}")
    print(f"Volume : {total_bytes / (1024 * 1024):.1f} Mo ({total_bytes} octets)")
    print(f"Duree : {elapsed:.2f} s")
    print(f"Debit moyen : {throughput:.2f} Mo/s")


if __name__ == '__main__':
    main()