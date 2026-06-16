import os
import collections
import asyncio
import aiohttp
from bs4 import BeautifulSoup
from urllib.parse import urljoin, unquote
import signal
import sys
import argparse
from tqdm.asyncio import tqdm

SKIP_EXISTING = True
BIG_FILE_THRESHOLD = 50 * 1024 * 1024
CONCURRENT_BIG = 1
CONCURRENT_SMALL = 3
MAX_CONCURRENT_SCANS = 30

shutdown_event = asyncio.Event()

stats = {
    "skipped": 0,
    "succeeded": 0,
    "failed": 0
}

def signal_handler():
    print("\n[!] Interrupt received — cleaning up and stopping...")
    shutdown_event.set()

async def get_entries(session, url, sem):
    async with sem:
        if shutdown_event.is_set(): return [], [], False
        
        try:
            async with session.get(url + "?ls=json", timeout=10) as r:
                if r.status == 200:
                    data = await r.json()
                    files, folders = [], []
                    for item in data:
                        name = item.get("name") or item.get("href")
                        if not name: continue
                        
                        full_url = urljoin(url, name)
                        
                        if not full_url.startswith(url) or len(full_url) <= len(url):
                            continue
                        
                        if item.get("type") == "dir" or name.endswith("/"):
                            folders.append((full_url, name.strip("/")))
                        else:
                            size = item.get("size", item.get("sz", 0))
                            files.append((full_url, name, size))
                    return folders, files, True
        except Exception:
            pass
            
        try:
            async with session.get(url, timeout=15) as r:
                r.raise_for_status()
                text = await r.text()
                soup = BeautifulSoup(text, "html.parser")
                files, folders = [], []
                for link in soup.find_all("a"):
                    href = link.get("href")
                    if not href or "?" in href:
                        continue
                        
                    full_url = urljoin(url, href)
                    
                    if not full_url.startswith(url) or len(full_url) <= len(url):
                        continue
                        
                    if href.endswith("/"):
                        folders.append((full_url, href.strip("/")))
                    else:
                        files.append((full_url, href, None))
                return folders, files, False
        except Exception as e:
            print(f"[ERROR] Failed to fetch {url}: {e}")
            return [], [], False

async def fetch_size(session, full_url, file_path, sem):
    if SKIP_EXISTING and os.path.exists(file_path):
        return full_url, file_path, os.path.getsize(file_path), True

    async with sem:
        if shutdown_event.is_set(): return full_url, file_path, 0, False
        try:
            async with session.head(full_url, timeout=10) as head:
                size = int(head.headers.get("Content-Length", 0))
        except Exception:
            size = 0
        return full_url, file_path, size, False

async def collect_all_files(session, root_url, dest, scan_sem):
    print("Scanning directory tree...")
    pending_folders = [(root_url, dest)]
    all_files = []
    provided_sizes = True
    
    while pending_folders and not shutdown_event.is_set():
        folder_tasks = [get_entries(session, url, scan_sem) for url, _ in pending_folders]
        results = await asyncio.gather(*folder_tasks, return_exceptions=True)
        
        next_pending_folders = []
        for (url, curr_dest), res in zip(pending_folders, results):
            if isinstance(res, Exception): 
                print(f"[ERROR] Failed scanning {url}: {res}")
                continue
                
            folders, files, has_sizes = res
            provided_sizes = provided_sizes and has_sizes
            
            for full_url, href, size in files:
                local_href = unquote(href)
                all_files.append((full_url, os.path.join(curr_dest, local_href), size))
                
            for full_url, subfolder_name in folders:
                local_subfolder = unquote(subfolder_name)
                folder_dest = os.path.join(curr_dest, local_subfolder)
                rel_path = os.path.relpath(folder_dest, dest)
                print(f"[SCAN] Discovered folder: {rel_path}")
                next_pending_folders.append((full_url, folder_dest))
                
        pending_folders = next_pending_folders

    if shutdown_event.is_set(): return []

    pending_downloads = []
    print(f"\n[INFO] Found {len(all_files)} total files in index. Verifying local files...")
    
    if provided_sizes:
        print("[INFO] Server provided sizes natively. Skipping HEAD requests!\n")
        for full_url, file_path, size in all_files:
            rel_file = os.path.relpath(file_path, dest)
            if SKIP_EXISTING and os.path.exists(file_path):
                if os.path.getsize(file_path) == size:
                    print(f"[SKIP] {rel_file} (Already complete)")
                    stats["skipped"] += 1
                else:
                    print(f"[RESUME] {rel_file} (Partial file detected)")
                    pending_downloads.append((full_url, file_path, size))
            else:
                print(f"[QUEUED] {rel_file} (New file)")
                pending_downloads.append((full_url, file_path, size))
    else:
        print("[INFO] Fetching missing file sizes from server...\n")
        size_tasks = [fetch_size(session, full_url, file_path, scan_sem) for full_url, file_path, _ in all_files]
        for i in range(0, len(size_tasks), 100):
            if shutdown_event.is_set(): break
            batch = size_tasks[i:i+100]
            results = await asyncio.gather(*batch)
            for full_url, file_path, size, is_skipped in results:
                rel_file = os.path.relpath(file_path, dest)
                if is_skipped and os.path.getsize(file_path) == size:
                    print(f"[SKIP] {rel_file} (Already complete)")
                    stats["skipped"] += 1
                else:
                    if is_skipped:
                        print(f"[RESUME] {rel_file} (Partial file detected)")
                    else:
                        print(f"[QUEUED] {rel_file} (New file)")
                    pending_downloads.append((full_url, file_path, size))
                    
    return pending_downloads

async def download_worker(session, deque_lock, shared_deque, overall_progress, worker_name, position, is_big_worker):
    while not shutdown_event.is_set():
        async with deque_lock:
            if not shared_deque:
                break
            if is_big_worker:
                full_url, file_path, file_size = shared_deque.popleft()
            else:
                full_url, file_path, file_size = shared_deque.pop()

        os.makedirs(os.path.dirname(file_path), exist_ok=True)
        tmp_path = file_path + ".part"
        filename = os.path.basename(file_path)
        color = "green" if is_big_worker else "cyan"
        
        max_retries = 3
        file_completed = False
        
        for attempt in range(max_retries):
            if shutdown_event.is_set():
                break
                
            start_byte = os.path.getsize(tmp_path) if os.path.exists(tmp_path) else 0
            
            if start_byte >= file_size:
                os.remove(tmp_path)
                start_byte = 0
                
            headers = {'Range': f'bytes={start_byte}-'} if start_byte > 0 else {}
            
            progress = tqdm(total=file_size, initial=start_byte, unit='iB', unit_scale=True, 
                            desc=f"[{worker_name}] {filename[:15]}", 
                            position=position, leave=False, colour=color)

            try:
                async with session.get(full_url, headers=headers, timeout=30) as r:
                    r.raise_for_status()
                    
                    if r.status == 200 and start_byte > 0:
                        start_byte = 0
                        progress.n = 0
                        progress.refresh()
                        mode = "wb"
                    else:
                        mode = "ab" if start_byte > 0 else "wb"
                    
                    with open(tmp_path, mode) as f:
                        async for chunk in r.content.iter_chunked(65536):
                            if shutdown_event.is_set():
                                f.close()
                                progress.close()
                                return
                            if chunk:
                                f.write(chunk)
                                progress.update(len(chunk))
                                    
                os.replace(tmp_path, file_path)
                stats["succeeded"] += 1
                progress.close()
                file_completed = True
                break
                
            except Exception as e:
                progress.close()
                if attempt < max_retries - 1 and not shutdown_event.is_set():
                    progress.write(f"[RETRYING] {filename} (Attempt {attempt+2}/{max_retries})")
                    await asyncio.sleep(2)
                else:
                    stats["failed"] += 1
                    progress.write(f"[ERROR] {filename}: {e}")
                    file_completed = True
                    
        if file_completed:
            overall_progress.update(1)
            overall_progress.set_postfix_str(f"Left in queue: {len(shared_deque)}")

async def main():
    parser = argparse.ArgumentParser(description="Async directory downloader.")
    parser.add_argument("url", help="Target URL directory to download")
    parser.add_argument("dest", help="Destination folder path")
    args = parser.parse_args()

    if sys.platform != 'win32':
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGINT, signal_handler)
        loop.add_signal_handler(signal.SIGTERM, signal_handler)
    else:
        signal.signal(signal.SIGINT, lambda s, f: signal_handler())
        signal.signal(signal.SIGTERM, lambda s, f: signal_handler())

    SERVER_URL = args.url
    if not SERVER_URL.endswith('/'):
        SERVER_URL += '/'
    
    DEST_DIR = args.dest
    if not os.path.exists(DEST_DIR):
        os.makedirs(DEST_DIR)
    
    conn = aiohttp.TCPConnector(limit=0)
    async with aiohttp.ClientSession(connector=conn) as session:
        scan_sem = asyncio.Semaphore(MAX_CONCURRENT_SCANS)
        
        pending_downloads = await collect_all_files(session, SERVER_URL, DEST_DIR, scan_sem)
        if shutdown_event.is_set(): return
        
        if not pending_downloads:
            print("\n[!] All files are already downloaded!")
        else:
            pending_downloads.sort(key=lambda x: x[2], reverse=True)
            
            shared_deque = collections.deque(pending_downloads)
            deque_lock = asyncio.Lock()

            overall_progress = tqdm(total=len(pending_downloads), desc="Overall File Progress", 
                                    position=0, leave=True, colour="magenta")
                                    
            overall_progress.set_postfix_str(f"Left in queue: {len(shared_deque)}")

            print(f"\n--- Download Configuration ---")
            print(f"Total Files Queued: {len(pending_downloads)}")
            print(f"Big file workers: {CONCURRENT_BIG}")
            print(f"Small file workers: {CONCURRENT_SMALL}\n")
            
            workers = []
            for i in range(CONCURRENT_BIG):
                workers.append(asyncio.create_task(
                    download_worker(session, deque_lock, shared_deque, overall_progress, f"BIG-{i+1}", i+1, True)
                ))
            for i in range(CONCURRENT_SMALL):
                workers.append(asyncio.create_task(
                    download_worker(session, deque_lock, shared_deque, overall_progress, f"SML-{i+1}", CONCURRENT_BIG + i + 1, False)
                ))
                
            await asyncio.gather(*workers)
            overall_progress.close()
        
    print("\n" + "="*50)
    print("                 FINAL SUMMARY")
    print("="*50)
    print(f"  Already existed / Skipped :  {stats['skipped']}")
    print(f"  Successfully downloaded   :  {stats['succeeded']}")
    print(f"  Failed downloads          :  {stats['failed']}")
    print("="*50)

if __name__ == "__main__":
    if sys.platform == 'win32':
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
