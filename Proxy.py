#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# CÔNG CỤ TẠO, KIỂM TRA VÀ LỌC PROXY TỐC ĐỘ CAO
# MỤC ĐÍCH: THU THẬP PROXY CÔNG KHAI HÀNG LOẠT, KIỂM TRA ĐA LUỒNG, XUẤT RA PROXY HOẠT ĐỘNG TỐT

import requests
import threading
import queue
import time
import socks
import socket
from concurrent.futures import ThreadPoolExecutor, as_completed
from bs4 import BeautifulSoup
import re
import sys

# ============================================
# CẤU HÌNH
# ============================================
PROXY_SOURCES = [
    "https://www.sslproxies.org/",
    "https://free-proxy-list.net/",
    "https://www.us-proxy.org/",
    "https://proxy-list.download/api/v1/get?type=http",
    "https://proxy-list.download/api/v1/get?type=https",
    "https://proxy-list.download/api/v1/get?type=socks4",
    "https://proxy-list.download/api/v1/get?type=socks5",
    "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=10000&country=all&ssl=all&anonymity=all",
    "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=socks4&timeout=10000&country=all",
    "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=socks5&timeout=10000&country=all",
    "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/http.txt",
    "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks4.txt",
    "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks5.txt",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/http.txt",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/https.txt",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks4.txt",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks5.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks4.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt",
    "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies.txt",
    "https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt",
    "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS4_RAW.txt",
    "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS5_RAW.txt",
    "https://openproxy.space/list/http",
    "https://openproxy.space/list/socks4",
    "https://openproxy.space/list/socks5",
    "https://proxylist.geonode.com/api/proxy-list?limit=500&page=1&sort_by=lastChecked&sort_type=desc&protocols=http,https,socks4,socks5",
]

TEST_URLS = [
    "http://httpbin.org/ip",
    "https://api.ipify.org?format=json",
    "http://ip-api.com/json/",
]

OUTPUT_FILE_WORKING = "working_proxies_fast.txt"  # Tệp chứa proxy nhanh đã lọc
OUTPUT_FILE_ALL = "all_proxies_collected.txt"     # Tệp chứa tất cả proxy thu thập được
MAX_THREADS_CHECK = 200                           # Số luồng kiểm tra đồng thời
TIMEOUT = 3                                       # Thời gian chờ kết nối (giây) - thấp để lọc proxy nhanh
MAX_WORKERS_SCRAPE = 20                           # Số luồng thu thập
RETEST_TOP_N = 50                                 # Kiểm tra lại N proxy nhanh nhất để đo tốc độ chính xác
SPEED_THRESHOLD = 1.5                             # Ngưỡng tốc độ (giây) để coi là "proxy nhanh"

# ============================================
# CẤU TRÚC DỮ LIỆU
# ============================================
all_proxies = set()          # Tập hợp tất cả proxy duy nhất
working_proxies = []         # Danh sách proxy hoạt động
proxy_lock = threading.Lock()
stats = {
    'scraped': 0,            # Số lượng đã thu thập
    'checked': 0,            # Số lượng đã kiểm tra
    'working_http': 0,       # Số lượng HTTP/HTTPS hoạt động
    'working_socks4': 0,     # Số lượng SOCKS4 hoạt động
    'working_socks5': 0,     # Số lượng SOCKS5 hoạt động
    'fast': 0                # Số lượng proxy nhanh (dưới ngưỡng)
}

# ============================================
# 1. THU THẬP PROXY TỪ CÁC NGUỒN
# ============================================
def scrape_from_url(url):
    """Trích xuất proxy từ một URL nguồn"""
    proxies_found = set()
    try:
        headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
        response = requests.get(url, headers=headers, timeout=15)
        content = response.text
        
        # Thử phân tích bảng HTML
        soup = BeautifulSoup(content, 'html.parser')
        for table in soup.find_all('table'):
            rows = table.find_all('tr')[1:]  # Bỏ qua hàng tiêu đề
            for row in rows:
                cols = row.find_all('td')
                if len(cols) >= 2:
                    ip = cols[0].text.strip()
                    port = cols[1].text.strip()
                    if re.match(r'^\d+\.\d+\.\d+\.\d+$', ip) and port.isdigit():
                        proxies_found.add(f"{ip}:{port}")
        
        # Tìm kiếm mẫu IP:PORT trong văn bản thuần
        ip_port_pattern = re.compile(r'\b(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}):(\d{2,5})\b')
        matches = ip_port_pattern.findall(content)
        for ip, port in matches:
            if all(0 <= int(part) <= 255 for part in ip.split('.')):
                proxies_found.add(f"{ip}:{port}")
                
    except Exception:
        pass
    
    return proxies_found

def scrape_all_sources():
    """Thu thập đa luồng từ tất cả các nguồn"""
    global all_proxies
    print(f"[THU THẬP] Bắt đầu quét từ {len(PROXY_SOURCES)} nguồn...")
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS_SCRAPE) as executor:
        futures = {executor.submit(scrape_from_url, url): url for url in PROXY_SOURCES}
        for future in as_completed(futures):
            url = futures[future]
            try:
                result = future.result()
                with proxy_lock:
                    before = len(all_proxies)
                    all_proxies.update(result)
                    added = len(all_proxies) - before
                    stats['scraped'] += added
                print(f"[THU THẬP] {url[:50]}... -> +{added} proxy (tổng: {len(all_proxies)})")
            except Exception:
                pass
    
    # Lưu tất cả proxy đã thu thập vào tệp
    with open(OUTPUT_FILE_ALL, 'w') as f:
        for proxy in sorted(all_proxies):
            f.write(f"{proxy}\n")
    print(f"[THU THẬP] Tổng số proxy duy nhất đã thu thập: {len(all_proxies)}")

# ============================================
# 2. KIỂM TRA PROXY (XÁC ĐỊNH LOẠI VÀ ĐO TỐC ĐỘ)
# ============================================
def check_proxy(proxy_str):
    """
    Kiểm tra một proxy với HTTP/HTTPS/SOCKS4/SOCKS5.
    Trả về từ điển chứa loại, tốc độ và trạng thái, hoặc None nếu không hoạt động.
    """
    results = []
    ip, port = proxy_str.split(':')
    port = int(port)
    
    # Kiểm tra HTTP
    for test_url in TEST_URLS[:1]:  # Chỉ dùng một URL để đo tốc độ
        try:
            start = time.time()
            proxies_dict = {
                'http': f'http://{proxy_str}',
                'https': f'http://{proxy_str}'
            }
            r = requests.get(test_url, proxies=proxies_dict, timeout=TIMEOUT)
            elapsed = time.time() - start
            if r.status_code == 200:
                results.append(('http', elapsed))
                break
        except:
            pass
    
    # Kiểm tra HTTPS
    try:
        start = time.time()
        proxies_dict = {
            'http': f'https://{proxy_str}',
            'https': f'https://{proxy_str}'
        }
        r = requests.get(TEST_URLS[1] if len(TEST_URLS) > 1 else TEST_URLS[0], 
                        proxies=proxies_dict, timeout=TIMEOUT, verify=False)
        elapsed = time.time() - start
        if r.status_code == 200:
            results.append(('https', elapsed))
    except:
        pass
    
    # Kiểm tra SOCKS4
    try:
        start = time.time()
        sock = socks.socksocket()
        sock.set_proxy(socks.SOCKS4, ip, port)
        sock.settimeout(TIMEOUT)
        sock.connect(('httpbin.org', 80))
        sock.send(b"GET /ip HTTP/1.1\r\nHost: httpbin.org\r\n\r\n")
        response = sock.recv(4096)
        elapsed = time.time() - start
        if b'200 OK' in response:
            results.append(('socks4', elapsed))
        sock.close()
    except:
        pass
    
    # Kiểm tra SOCKS5
    try:
        start = time.time()
        sock = socks.socksocket()
        sock.set_proxy(socks.SOCKS5, ip, port)
        sock.settimeout(TIMEOUT)
        sock.connect(('httpbin.org', 80))
        sock.send(b"GET /ip HTTP/1.1\r\nHost: httpbin.org\r\n\r\n")
        response = sock.recv(4096)
        elapsed = time.time() - start
        if b'200 OK' in response:
            results.append(('socks5', elapsed))
        sock.close()
    except:
        pass
    
    if results:
        # Trả về kết quả nhanh nhất tìm được
        best = min(results, key=lambda x: x[1])
        return {
            'proxy': proxy_str,
            'type': best[0],
            'speed': best[1],
            'working': True
        }
    return None

def worker_check(queue_in, queue_out):
    """Luồng công nhân thực hiện kiểm tra proxy"""
    while True:
        try:
            proxy_str = queue_in.get(timeout=1)
        except queue.Empty:
            break
        
        result = check_proxy(proxy_str)
        if result:
            queue_out.put(result)
        queue_in.task_done()

def check_all_proxies():
    """Kiểm tra đa luồng tất cả proxy đã thu thập"""
    global working_proxies
    print(f"\n[KIỂM TRA] Bắt đầu kiểm tra {len(all_proxies)} proxy với {MAX_THREADS_CHECK} luồng...")
    
    q_in = queue.Queue()
    q_out = queue.Queue()
    
    # Đổ đầy hàng đợi đầu vào
    for proxy in all_proxies:
        q_in.put(proxy)
    
    # Khởi chạy các luồng
    threads = []
    for _ in range(min(MAX_THREADS_CHECK, len(all_proxies))):
        t = threading.Thread(target=worker_check, args=(q_in, q_out))
        t.start()
        threads.append(t)
    
    # Chờ tất cả luồng hoàn thành
    for t in threads:
        t.join()
    
    # Thu thập kết quả từ hàng đợi đầu ra
    while not q_out.empty():
        result = q_out.get()
        working_proxies.append(result)
        with proxy_lock:
            stats['checked'] += 1
            if result['type'] in ['http', 'https']:
                stats['working_http'] += 1
            elif result['type'] == 'socks4':
                stats['working_socks4'] += 1
            elif result['type'] == 'socks5':
                stats['working_socks5'] += 1
    
    print(f"[KIỂM TRA] Hoàn tất. Số proxy hoạt động tìm thấy: {len(working_proxies)}")

# ============================================
# 3. LỌC PROXY NHANH
# ============================================
def filter_fast_proxies():
    """Chỉ chọn những proxy có tốc độ dưới ngưỡng quy định"""
    fast_proxies = []
    
    # Sắp xếp theo tốc độ tăng dần
    sorted_proxies = sorted(working_proxies, key=lambda x: x['speed'])
    
    # Kiểm tra lại chính xác top-N proxy nhanh nhất
    print(f"\n[LỌC] Đang kiểm tra lại {RETEST_TOP_N} proxy nhanh nhất...")
    retested = []
    for item in sorted_proxies[:RETEST_TOP_N]:
        result = check_proxy(item['proxy'])
        if result and result['speed'] < SPEED_THRESHOLD:
            result['retested'] = True
            retested.append(result)
            print(f"  {result['proxy']} -> {result['type']} : {result['speed']:.3f}s (NHANH)")
    
    # Thêm các proxy còn lại đạt ngưỡng trong lần kiểm tra đầu
    for item in sorted_proxies:
        if item['speed'] < SPEED_THRESHOLD and item not in [x for x in retested if x['proxy'] == item['proxy']]:
            item['retested'] = False
            retested.append(item)
    
    # Sắp xếp danh sách cuối cùng theo tốc độ
    retested.sort(key=lambda x: x['speed'])
    stats['fast'] = len(retested)
    
    # Lưu vào tệp
    with open(OUTPUT_FILE_WORKING, 'w') as f:
        f.write("# ĐỊNH DẠNG: IP:PORT LOẠI TỐC_ĐỘ(giây) ĐÃ_KIỂM_TRA_LẠI\n")
        for item in retested:
            f.write(f"{item['proxy']} {item['type']} {item['speed']:.3f} {item.get('retested', False)}\n")
    
    print(f"\n[LỌC] Đã chọn được {len(retested)} proxy nhanh từ tổng số {len(working_proxies)} proxy hoạt động")
    return retested

# ============================================
# 4. THU THẬP BỔ SUNG TỪ API CHUYÊN DỤNG
# ============================================
def scrape_geonode_api():
    """Thu thập qua GeoNode API (yêu cầu tham số bổ sung)"""
    proxies_found = set()
    try:
        for page in range(1, 6):
            url = f"https://proxylist.geonode.com/api/proxy-list?limit=500&page={page}&sort_by=lastChecked&sort_type=desc&protocols=http,https,socks4,socks5&speed=fast&google=0"
            response = requests.get(url, timeout=10)
            data = response.json()
            for item in data.get('data', []):
                ip = item.get('ip')
                port = item.get('port')
                if ip and port:
                    proxies_found.add(f"{ip}:{port}")
    except:
        pass
    return proxies_found

# ============================================
# HÀM CHÍNH
# ============================================
def main():
    print("""
    ╔══════════════════════════════════════════╗
    ║   MÁY TẠO & LỌC PROXY NHANH v2.0        ║
    ║   Nguồn: {:<3} | Luồng: {:<4}              ║
    ║   Timeout: {:<3}s | Ngưỡng nhanh: {:<4}s    ║
    ╚══════════════════════════════════════════╝
    """.format(len(PROXY_SOURCES), MAX_THREADS_CHECK, TIMEOUT, SPEED_THRESHOLD))
    
    # Giai đoạn 1: Thu thập
    start_time = time.time()
    scrape_all_sources()
    
    # Thu thập bổ sung qua API
    print("\n[THU THẬP] Đang thu thập thêm từ GeoNode API...")
    geonode_proxies = scrape_geonode_api()
    all_proxies.update(geonode_proxies)
    print(f"[THU THẬP] GeoNode cung cấp thêm {len(geonode_proxies)} proxy. Tổng: {len(all_proxies)}")
    
    # Giai đoạn 2: Kiểm tra
    check_all_proxies()
    
    # Giai đoạn 3: Lọc proxy nhanh
    fast_list = filter_fast_proxies()
    
    # Thống kê cuối cùng
    elapsed_total = time.time() - start_time
    print(f"""
    ╔══════════════════════════════════╗
    ║        KẾT QUẢ HOẠT ĐỘNG       ║
    ╠══════════════════════════════════╣
    ║ Tổng thu thập:     {len(all_proxies):>5}        ║
    ║ Đã kiểm tra:       {stats['checked']:>5}        ║
    ║ HTTP/HTTPS:        {stats['working_http']:>5}        ║
    ║ SOCKS4:            {stats['working_socks4']:>5}        ║
    ║ SOCKS5:            {stats['working_socks5']:>5}        ║
    ║ NHANH (<{SPEED_THRESHOLD}s):     {stats['fast']:>5}        ║
    ╠══════════════════════════════════╣
    ║ File nhanh: {OUTPUT_FILE_WORKING} ║
    ║ File tất cả: {OUTPUT_FILE_ALL} ║
    ║ Thời gian: {elapsed_total:.1f} giây            ║
    ╚══════════════════════════════════╝
    """)
    
    # In ra top 10 proxy nhanh nhất
    print("\n[TOP 10 PROXY NHANH NHẤT]")
    for i, item in enumerate(fast_list[:10], 1):
        print(f"  {i:2d}. {item['proxy']:22s} | {item['type']:6s} | {item['speed']:.3f}s")
    
    print(f"\n[HOÀN TẤT] Danh sách đã được lưu vào '{OUTPUT_FILE_WORKING}'")

if __name__ == "__main__":
    # Tắt cảnh báo SSL khi kiểm tra
    import urllib3
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    main()
