import json
import os
import socket
import threading
import time
from collections import defaultdict

HOST = "0.0.0.0"
TCP_PORT = 5000
UDP_PORT = 5001
QUEUE_FILE = os.path.join(os.path.dirname(__file__), "..", "data", "messages.json")

clients = {}                 # client_id -> socket
subscriptions = set()        # client IDs subscribed to alerts
offline_messages = defaultdict(list)
clients_lock = threading.Lock()
queue_lock = threading.Lock()
send_locks = {}

def send_json(conn, data):
    """Send one JSON message (newline-delimited) safely on a TCP connection."""
    lock = send_locks.setdefault(conn, threading.Lock())
    payload = (json.dumps(data, ensure_ascii=False) + "\n").encode("utf-8")
    with lock:
        conn.sendall(payload)

def load_queue():
    global offline_messages
    if os.path.exists(QUEUE_FILE):
        try:
            with open(QUEUE_FILE, "r", encoding="utf-8") as f:
                raw = json.load(f)
            offline_messages = defaultdict(list, raw)
        except (json.JSONDecodeError, OSError):
            print("[QUEUE] Không đọc được file hàng đợi; bắt đầu với hàng đợi rỗng.")

def save_queue():
    os.makedirs(os.path.dirname(QUEUE_FILE), exist_ok=True)
    temp_file = QUEUE_FILE + ".tmp"
    with open(temp_file, "w", encoding="utf-8") as f:
        json.dump(dict(offline_messages), f, ensure_ascii=False, indent=2)
    os.replace(temp_file, QUEUE_FILE)

def deliver_or_queue(target_id, message):
    with clients_lock:
        target = clients.get(target_id)
    if target:
        try:
            send_json(target, {"type": "notification", "message": message})
            return "delivered"
        except OSError:
            pass
    with queue_lock:
        offline_messages[target_id].append(message)
        save_queue()
    return "queued"

def handle_rpc(method, params):
    if method == "average_speed":
        distance = float(params["distance_km"])
        hours = float(params["time_hours"])
        if hours <= 0:
            raise ValueError("Thời gian phải lớn hơn 0.")
        return round(distance / hours, 2)
    if method == "fuel_consumption":
        distance = float(params["distance_km"])
        fuel = float(params["fuel_liters"])
        if distance <= 0:
            raise ValueError("Quãng đường phải lớn hơn 0.")
        return round(fuel / distance * 100, 2)
    if method == "estimated_time":
        distance = float(params["remaining_km"])
        speed = float(params["speed_kmh"])
        if speed <= 0:
            raise ValueError("Tốc độ phải lớn hơn 0.")
        return round(distance / speed, 2)
    raise ValueError("Không tìm thấy hàm RPC.")

def tcp_client_thread(conn, address):
    client_id = None
    print(f"[TCP] Có kết nối từ {address}")
    try:
        reader = conn.makefile("r", encoding="utf-8")
        for line in reader:
            try:
                request = json.loads(line)
                action = request.get("action")
                request_id = request.get("request_id")

                if action == "register":
                    client_id = request["client_id"]
                    with clients_lock:
                        clients[client_id] = conn
                    send_json(conn, {"type": "response", "request_id": request_id,
                                     "ok": True, "result": f"Đã kết nối với {client_id}"})
                    # Deliver persistent messages after reconnect.
                    with queue_lock:
                        waiting = offline_messages.pop(client_id, [])
                        save_queue()
                    for msg in waiting:
                        send_json(conn, {"type": "notification", "message": msg})
                    if waiting:
                        print(f"[QUEUE] Đã gửi {len(waiting)} tin đang chờ cho {client_id}")

                elif action == "maintenance":
                    result = f"Server đã tiếp nhận yêu cầu bảo dưỡng của {client_id}."
                    send_json(conn, {"type": "response", "request_id": request_id,
                                     "ok": True, "result": result})

                elif action == "rpc":
                    result = handle_rpc(request["method"], request.get("params", {}))
                    send_json(conn, {"type": "response", "request_id": request_id,
                                     "ok": True, "result": result})

                elif action == "subscribe":
                    with clients_lock:
                        subscriptions.add(client_id)
                    send_json(conn, {"type": "response", "request_id": request_id,
                                     "ok": True, "result": "Đã đăng ký nhận cảnh báo."})

                elif action == "direct":
                    target_id = request["target_id"]
                    with clients_lock:
                        target = clients.get(target_id)
                    if target:
                        send_json(target, {"type": "notification",
                                           "message": f"Tin nhắn trực tiếp từ {client_id}: {request['message']}"})
                        result = f"Đã gửi trực tiếp đến {target_id}."
                    else:
                        result = f"{target_id} đang ngoại tuyến; tin nhắn trực tiếp không được gửi."
                    send_json(conn, {"type": "response", "request_id": request_id,
                                     "ok": True, "result": result})

                elif action == "persistent":
                    target_id = request["target_id"]
                    msg = f"Tin nhắn từ {client_id}: {request['message']}"
                    status = deliver_or_queue(target_id, msg)
                    result = "Đã gửi tin nhắn." if status == "delivered" else "Người nhận ngoại tuyến; đã lưu tin nhắn vào hàng đợi."
                    send_json(conn, {"type": "response", "request_id": request_id,
                                     "ok": True, "result": result})

                elif action == "publish_alert":
                    alert = f"CẢNH BÁO từ {client_id}: {request['message']}"
                    with clients_lock:
                        recipients = list(subscriptions)
                    delivered = 0
                    for recipient in recipients:
                        if recipient != client_id and deliver_or_queue(recipient, alert) == "delivered":
                            delivered += 1
                    send_json(conn, {"type": "response", "request_id": request_id,
                                     "ok": True, "result": f"Đã phát cảnh báo đến {len(recipients)} người đăng ký; hiện gửi trực tiếp được {delivered}."})
                else:
                    send_json(conn, {"type": "response", "request_id": request_id,
                                     "ok": False, "error": "Action không hợp lệ."})
            except Exception as exc:
                try:
                    send_json(conn, {"type": "response",
                                     "request_id": request.get("request_id") if 'request' in locals() else None,
                                     "ok": False, "error": str(exc)})
                except OSError:
                    break
    except (OSError, ConnectionError):
        pass
    finally:
        if client_id:
            with clients_lock:
                if clients.get(client_id) is conn:
                    clients.pop(client_id, None)
                # Giữ đăng ký Pub/Sub khi Client ngắt kết nối để cảnh báo có thể được xếp hàng.
        send_locks.pop(conn, None)
        conn.close()
        print(f"[TCP] Ngắt kết nối: {client_id or address}")

def udp_server():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((HOST, UDP_PORT))
    print(f"[UDP] Đang nhận dữ liệu cảm biến tại cổng {UDP_PORT}")
    while True:
        data, addr = sock.recvfrom(4096)
        try:
            packet = json.loads(data.decode("utf-8"))
            print(
                f"[SENSOR] {packet.get('car_id')} | "
                f"Tốc độ: {packet.get('speed')} km/h | "
                f"Nhiệt độ: {packet.get('temperature')} °C | "
                f"Nhiên liệu: {packet.get('fuel')}% | "
                f"Áp suất lốp: {packet.get('tire_pressure')} bar"
            )
            # Simple alert rules for demonstration.
            alerts = []
            if packet.get("temperature", 0) >= 110:
                alerts.append("Nhiệt độ động cơ cao")
            if packet.get("fuel", 100) <= 10:
                alerts.append("Nhiên liệu thấp")
            if not 1.8 <= packet.get("tire_pressure", 2.3) <= 2.8:
                alerts.append("Áp suất lốp bất thường")
            if alerts:
                car_id = packet.get("car_id", "UNKNOWN")
                alert_text = ", ".join(alerts)
                with clients_lock:
                    recipients = list(subscriptions)
                for recipient in recipients:
                    deliver_or_queue(recipient, f"CẢNH BÁO xe {car_id}: {alert_text}")
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
            print(f"[UDP] Gói dữ liệu không hợp lệ từ {addr}")

def main():
    load_queue()
    threading.Thread(target=udp_server, daemon=True).start()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((HOST, TCP_PORT))
    server.listen()
    print(f"[SERVER] TCP đang lắng nghe tại cổng {TCP_PORT}")
    print("[SERVER] Nhấn Ctrl+C để dừng.")
    try:
        while True:
            conn, address = server.accept()
            threading.Thread(target=tcp_client_thread, args=(conn, address), daemon=True).start()
    except KeyboardInterrupt:
        print("\n[SERVER] Đang dừng...")
    finally:
        server.close()

if __name__ == "__main__":
    main()
