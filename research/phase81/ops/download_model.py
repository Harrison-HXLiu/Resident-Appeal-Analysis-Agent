#!/usr/bin/env python3
"""Resumable, multi-connection, SHA-256 verified downloader for Qwen3.5-9B.
Weights/LFS: ModelScope (bytes verified equal to HF LFS sha256); non-LFS: hf-mirror at HF revision."""
import concurrent.futures as cf
import hashlib
import json
import os
import sys
import time
import urllib.request

MS_BASE = "https://www.modelscope.cn/models/Qwen/Qwen3.5-9B/resolve/master/"
HF_BASE = "https://hf-mirror.com/Qwen/Qwen3.5-9B/resolve/main/"
DEST = "/root/autodl-tmp/rads/models/Qwen3.5-9B"
STATE = "/root/autodl-tmp/rads/control/model_download_state.json"
LOG = "/root/autodl-tmp/rads/logs/model_download.log"
WORKERS = int(os.environ.get("DL_WORKERS", "8"))
CHUNK = int(os.environ.get("DL_CHUNK_MB", "64")) * 1024 * 1024
HF_REV = "c202236235762e1c871ad0ccb60c8ee5ba337b9a"
MS_REV = "e8885939589b1e032d291a1ceefd21b775e6277e"
# name: (size, sha256 or None, hf_git_blob_oid or '', is_lfs)
FILES = {
    ".gitattributes": (1570, None, "52373fe24473b1aa44333d318f578ae6bf04b49b", False),
    "LICENSE": (11544, None, "f938136e3adacfd92be087f6e113b5d6d97f678f", False),
    "README.md": (77643, "c5f5a8c2dddab69cfbf05279235aa5fddb137939a06539c4c7637aa900fef6d0", "0f3972cb2c995a86bde9ac92440da530fe2b2c68", False),
    "chat_template.jinja": (7756, "a4aee8afcf2e0711942cf848899be66016f8d14a889ff9ede07bca099c28f715", "a585dec894e63da457d9440ec6aa7caa16d20860", False),
    "config.json": (3126, "d0883072e01861ed0b2d47be3c16c36a8e81c224c7ffaa310c6558fb3f932b05", "273ce437e01baf96a07cd9eb3d5f48bac8d7c657", False),
    "merges.txt": (3353259, "a9d356d7bdf1ef4949e3e748e95b8e10ad9d4e2e838eddc38a0a7b6b94d1db8d", "a494e019ca1502219fd0128658b979e5f05ae8e8", True),
    "model.safetensors-00001-of-00004.safetensors": (5276436216, "db6f444b43d318c92f360a13a25561a6a65b10c0631b8ed305a426dbaa6c380e", "dfcd6f97b641f0447db5697eca1f4e227c84449c", True),
    "model.safetensors-00002-of-00004.safetensors": (5335161512, "31c7d7e2dd5d207840b31cc59083c8f4c4718959149e0358c0364052bb9a0330", "645b45d883adaee57a4dbbf75577fa634d20c6b5", True),
    "model.safetensors-00003-of-00004.safetensors": (5368717440, "7ec36ba3a4176a44c3c0876ad80c56a2f70c84bf008d82e9501df642f17dadec", "20f21fdc49bdca8f021badede1ec436d8241f1e2", True),
    "model.safetensors-00004-of-00004.safetensors": (3325995712, "b62b0c4cd7e44edee103ee8f4fe225f246d5e768e07bfd5f25b63a8aa1fdd0c6", "5a0f71d358bf91155d46e610dc32db45989a1a5f", True),
    "model.safetensors.index.json": (79657, "26d3539b516be613f39563617cb9d33b3f83d401298125be392c80cefb8f7fe5", "e4c1cb7dba5096b43b9d92bc781aba5e3aa8acd8", False),
    "preprocessor_config.json": (390, "27225450ac9c6529872ee1924fcb0962ff5634834f817040f444118116f4e516", "2ea84a437d448ff71b08df68fdd949d5cc4ebb64", False),
    "tokenizer.json": (12807982, "5f9e4d4901a92b997e463c1f46055088b6cca5ca61a6522d1b9f64c4bb81cb42", "a73a846725794819aa6e1c9e97d8dc9671c2006d", True),
    "tokenizer_config.json": (16710, "316230d6a809701f4db5ea8f8fc862bc3a6f3229c937c174e674ff3ca0a64ac8", "eda48d3e75a8e59a8479ee4ec8b37f76e711d9c1", False),
    "video_preprocessor_config.json": (385, "7768af27c1fafa9cc9011c1dc20067e03f8915e03b63504550e11d5066986d13", "3ba673a5ad7d4d13f54155ecd38b2a94a6dac8fe", False),
    "vocab.json": (6722759, "ce99b4cb2983d118806ce0a8b777a35b093e2000a503ebde25853284c9dfa003", "0aa0ce0658d60ac4a5d609f4eadb0e8e43514176", True),
}


def log(msg):
    line = time.strftime("%Y-%m-%d %H:%M:%S ") + msg
    print(line, flush=True)
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(line + "\n")


def load_state():
    if os.path.exists(STATE):
        return json.load(open(STATE, encoding="utf-8"))
    return {"files": {}}


def save_state(state):
    tmp = STATE + ".tmp"
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(8 * 1024 * 1024)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def git_blob_sha1(path):
    data = open(path, "rb").read()
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def fetch_range(url, start, end, path, timeout=180):
    req = urllib.request.Request(url, headers={"Range": f"bytes={start}-{end}", "User-Agent": "Mozilla/5.0 rads-phase81/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        if r.status != 206:
            raise RuntimeError(f"expected HTTP 206, got {r.status}")
        cr = r.headers.get("Content-Range", "")
        if not cr.startswith(f"bytes {start}-{end}/"):
            raise RuntimeError(f"bad Content-Range {cr!r} for {start}-{end}")
        fd = os.open(path, os.O_RDWR)
        try:
            pos = start
            while pos <= end:
                buf = r.read(min(1024 * 1024, end - pos + 1))
                if not buf:
                    raise RuntimeError(f"short read at {pos} (chunk {start}-{end})")
                pos += os.pwrite(fd, buf, pos)
        finally:
            os.close(fd)
    return end - start + 1


def download_chunk(job):
    name, idx, start, end = job
    path = os.path.join(DEST, name)
    last = None
    for attempt in range(1, 7):
        try:
            n = fetch_range(MS_BASE + name, start, end, path)
            return name, idx, n, None
        except Exception as e:
            last = repr(e)
            time.sleep(min(2 * attempt, 12))
    return name, idx, 0, last


def download_small(name, size, use_hf):
    url = (HF_BASE if use_hf else MS_BASE) + name
    path = os.path.join(DEST, name)
    for attempt in range(1, 6):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 rads-phase81/1.0"})
            with urllib.request.urlopen(req, timeout=120) as r, open(path + ".part", "wb") as f:
                while True:
                    b = r.read(1024 * 1024)
                    if not b:
                        break
                    f.write(b)
            if os.path.getsize(path + ".part") != size:
                raise RuntimeError(f"size mismatch {os.path.getsize(path + '.part')} != {size}")
            os.replace(path + ".part", path)
            return
        except Exception as e:
            log(f"small retry {name} attempt {attempt}: {e!r}")
            time.sleep(3 * attempt)
    raise RuntimeError(f"failed small file {name}")


def verify_file(name, path):
    size, sha, oid, is_lfs = FILES[name]
    if os.path.getsize(path) != size:
        return None, f"size {os.path.getsize(path)} != {size}"
    if not is_lfs and oid:
        gb = git_blob_sha1(path)
        if gb != oid:
            return None, f"git_blob_sha1 {gb} != {oid}"
    if sha:
        actual = sha256_file(path)
        if actual != sha:
            return actual, f"sha256 {actual} != {sha}"
        return actual, None
    return sha256_file(path), None


def main():
    os.makedirs(DEST, exist_ok=True)
    state = load_state()
    state.update(hf_revision=HF_REV, modelscope_revision=MS_REV, ms_base=MS_BASE, hf_base=HF_BASE)
    state.setdefault("files", {})
    log(f"START download files={len(FILES)} total_bytes={sum(v[0] for v in FILES.values())} workers={WORKERS} chunk_mb={CHUNK//1048576}")
    pending = []
    for name, (size, sha, oid, is_lfs) in FILES.items():
        path = os.path.join(DEST, name)
        fs = state["files"].setdefault(name, {"size": size})
        if os.path.exists(path):
            actual, err = verify_file(name, path)
            if err is None:
                fs.update(done=True, verified_sha256=actual)
                continue
            log(f"existing invalid {name}: {err}; will redownload")
            if is_lfs:
                os.remove(path)
        fs["done"] = False
        pending.append(name)
    save_state(state)

    small = [n for n in pending if FILES[n][0] <= 16 * 1024 * 1024]
    big = [n for n in pending if FILES[n][0] > 16 * 1024 * 1024]
    for name in small:
        size, sha, oid, is_lfs = FILES[name]
        download_small(name, size, use_hf=not is_lfs)
        actual, err = verify_file(name, os.path.join(DEST, name))
        if err:
            raise RuntimeError(f"verify failed {name}: {err}")
        state["files"][name].update(done=True, verified_sha256=actual)
        save_state(state)
        log(f"OK small {name} bytes={size} sha256={actual[:16]} source={'hf-mirror' if not is_lfs else 'modelscope'}")

    for name in big:
        size, sha, oid, _ = FILES[name]
        fs = state["files"][name]
        path = os.path.join(DEST, name)
        nchunks = (size + CHUNK - 1) // CHUNK
        if not os.path.exists(path) or os.path.getsize(path) != size:
            with open(path, "wb") as f:
                f.truncate(size)
            fs["done_chunks"] = []
        done_set = set(fs.get("done_chunks", []))
        fs["total_chunks"] = nchunks
        save_state(state)
        jobs = []
        for idx in range(nchunks):
            if idx in done_set:
                continue
            start = idx * CHUNK
            jobs.append((name, idx, start, min(size - 1, start + CHUNK - 1)))
        log(f"BIG {name} size={size} chunks={nchunks} remaining={len(jobs)}")
        t0 = time.time()
        got = 0
        with cf.ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = [ex.submit(download_chunk, j) for j in jobs]
            for fut in cf.as_completed(futs):
                _n, idx, nb, err = fut.result()
                if err is not None:
                    log(f"CHUNK_FAIL {name} idx={idx} err={err}")
                    continue
                done_set.add(idx)
                got += nb
                fs["done_chunks"] = sorted(done_set)
                save_state(state)
                if len(done_set) % 8 == 0 or len(done_set) == nchunks:
                    el = max(time.time() - t0, 1e-3)
                    log(f"PROGRESS {name} {len(done_set)}/{nchunks} chunks rate_last={got/el/1048576:.2f} MiB/s")
        if len(done_set) < nchunks:
            raise RuntimeError(f"incomplete {name}: {len(done_set)}/{nchunks} chunks")
        log(f"VERIFY {name} sha256 ...")
        actual = sha256_file(path)
        if actual != sha:
            fs["done"] = False
            fs["bad_sha256"] = actual
            save_state(state)
            raise RuntimeError(f"sha mismatch {name}: {actual} != {sha}")
        fs.update(done=True, verified_sha256=actual, verified_at=time.strftime("%Y-%m-%d %H:%M:%S"))
        save_state(state)
        log(f"OK big {name} sha256={actual[:16]}")

    all_ok = all(state["files"].get(n, {}).get("done") for n in FILES)
    state["all_done"] = all_ok
    state["completed_at"] = time.strftime("%Y-%m-%d %H:%M:%S") if all_ok else None
    save_state(state)
    if all_ok:
        manifest = {
            "model": "Qwen/Qwen3.5-9B",
            "hf_revision": HF_REV,
            "modelscope_revision": MS_REV,
            "modelscope_endpoint": MS_BASE,
            "hf_endpoint": HF_BASE,
            "license": "apache-2.0",
            "provenance_note": "LFS weights/tokenizer/merges/vocab sha256 byte-identical between HF lfs.oid and ModelScope; non-LFS files fetched from hf-mirror at HF revision and verified by HF git blob sha1 + sha256.",
            "total_bytes": sum(v[0] for v in FILES.values()),
            "files": {n: {"size": v[0], "sha256": state["files"][n]["verified_sha256"], "hf_git_oid": v[2], "is_lfs": v[3]} for n, v in FILES.items()},
            "completed_at": state["completed_at"],
        }
        json.dump(manifest, open(os.path.join(DEST, "DOWNLOAD_MANIFEST.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=2)
        log(f"ALL_DONE total_bytes={manifest['total_bytes']}")
    else:
        log("PARTIAL_DONE")
        sys.exit(2)


if __name__ == "__main__":
    main()
