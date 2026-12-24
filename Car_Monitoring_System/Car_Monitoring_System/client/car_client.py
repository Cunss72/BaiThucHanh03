import json
import socket
import threading
import time
import random
import uuid

SERVER_HOST = "127.0.0.1"  # Đổi thành IP máy chạy Server nếu chạy trên nhiều máy.
TCP_PORT = 5000
UDP_PORT = 5001

class CarClient:
    def __init__(self, car_id):
        self.car_id = car_id
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.send_lock = threading.Lock()
        self.pending = {}
        self.pending_lock = threading.Lock()
        self.running = True
        self.udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def connect(self):
        self.sock.connect((SERVER_HOST, TCP_PORT))
        threading.Thread(target=self.receive_loop, daemon=True).start()
        result = self.request({"action": "register", "client_id": self.car_id})
        print("[KẾT NỐI]", result)

    def receive_loop(self):
        reader = self.sock.makefile("r", encoding="utf-8")
        try:
            for line in reader:
                data = json.loads(line)
                if data.get("type") == "response":
                    request_id = data.get("request_id")
                    with self.pending_lock:
                        event, holder = self.pending.get(request_id, (None, None))
                    if event:
                        holder["data"] = data
                        event.set()
                elif data.get("type") == "notification":
                    print(f"\n[THÔNG BÁO] {data.get('message')}")
                    print("Chọn chức năng: ", end="", flush=True)
        except (OSError, json.JSONDecodeError):
            pass
        finally:
            self.running = False

    def request(self, payload):
        request_id = str(uuid.uuid4())
        event = threading.Event()
        holder = {}
        payload["request_id"] = request_id
        with self.pending_lock:
            self.pending[request_id] = (event, holder)
        with self.send_lock:
            self.sock.sendall((json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8"))
        if not event.wait(5):
            with self.pending_lock:
                self.pending.pop(request_id, None)
            raise TimeoutError("Server không phản hồi.")
        with self.pending_lock:
            self.pending.pop(request_id, None)
        response = holder["data"]
        if not response.get("ok"):
            raise RuntimeError(response.get("error", "Có lỗi từ Server"))
        return response.get("result")

    def stream_sensors(self):
        print("[STREAM] Bắt đầu gửi dữ liệu cảm biến mỗi 1 giây. Nhấn Ctrl+C để dừng.")
        speed = 40
        fuel = 80.0
        while self.running:
            speed = max(0, min(120, speed + random.randint(-8, 10)))
            fuel = max(0, fuel - random.uniform(0.0, 0.25))
            packet = {
                "car_id": self.car_id,
                "speed": speed,
                "temperature": random.randint(82, 115),
                "fuel": round(fuel, 1),
                "tire_pressure": round(random.uniform(1.7, 2.9), 1),
                "timestamp": time.strftime("%H:%M:%S")
            }
            self.udp_sock.sendto(
                json.dumps(packet).encode("utf-8"),
                (SERVER_HOST, UDP_PORT)
            )
            time.sleep(1)

    def close(self):
        self.running = False
        self.udp_sock.close()
        self.sock.close()

def main():
    car_id = input("Nhập mã ô tô (ví dụ CAR001): ").strip().upper() or "CAR001"
    car = CarClient(car_id)
    try:
        car.connect()
        while car.running:
            print("\n========== Ô TÔ CLIENT ==========")
            print("1. Gửi yêu cầu bảo dưỡng (TCP)")
            print("2. Gọi RPC - Tính tốc độ trung bình")
            print("3. Gọi RPC - Tính tiêu thụ nhiên liệu")
            print("4. Gọi RPC - Ước tính thời gian di chuyển")
            print("5. Đăng ký nhận cảnh báo (Pub/Sub)")
            print("6. Gửi tin nhắn trực tiếp (Temporary)")
            print("7. Gửi tin nhắn bền vững (Persistent Queue)")
            print("8. Phát cảnh báo (Publish)")
            print("9. Bắt đầu gửi dữ liệu cảm biến (UDP Streaming)")
            print("0. Thoát")
            choice = input("Chọn chức năng: ").strip()

            try:
                if choice == "1":
                    print(car.request({"action": "maintenance"}))
                elif choice == "2":
                    d = float(input("Quãng đường (km): "))
                    t = float(input("Thời gian (giờ): "))
                    result = car.request({"action": "rpc", "method": "average_speed",
                                          "params": {"distance_km": d, "time_hours": t}})
                    print(f"Tốc độ trung bình: {result} km/h")
                elif choice == "3":
                    d = float(input("Quãng đường (km): "))
                    f = float(input("Nhiên liệu tiêu thụ (lít): "))
                    result = car.request({"action": "rpc", "method": "fuel_consumption",
                                          "params": {"distance_km": d, "fuel_liters": f}})
                    print(f"Mức tiêu thụ: {result} lít/100km")
                elif choice == "4":
                    d = float(input("Quãng đường còn lại (km): "))
                    s = float(input("Tốc độ dự kiến (km/h): "))
                    result = car.request({"action": "rpc", "method": "estimated_time",
                                          "params": {"remaining_km": d, "speed_kmh": s}})
                    print(f"Thời gian dự kiến: {result} giờ")
                elif choice == "5":
                    print(car.request({"action": "subscribe"}))
                elif choice == "6":
                    target = input("Mã xe nhận: ").strip().upper()
                    message = input("Nội dung: ")
                    print(car.request({"action": "direct", "target_id": target, "message": message}))
                elif choice == "7":
                    target = input("Mã xe nhận: ").strip().upper()
                    message = input("Nội dung: ")
                    print(car.request({"action": "persistent", "target_id": target, "message": message}))
                elif choice == "8":
                    message = input("Nội dung cảnh báo: ")
                    print(car.request({"action": "publish_alert", "message": message}))
                elif choice == "9":
                    try:
                        car.stream_sensors()
                    except KeyboardInterrupt:
                        print("\n[STREAM] Đã dừng gửi dữ liệu.")
                elif choice == "0":
                    break
                else:
                    print("Lựa chọn không hợp lệ.")
            except (ValueError, RuntimeError, TimeoutError, OSError) as exc:
                print("[LỖI]", exc)
    except (ConnectionRefusedError, OSError) as exc:
        print("[LỖI] Không kết nối được Server:", exc)
    finally:
        car.close()
        print("Đã thoát Client.")

if __name__ == "__main__":
    main()
