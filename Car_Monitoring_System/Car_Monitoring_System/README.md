# Car Monitoring System – Mô phỏng hệ thống giám sát ô tô

Dự án Python mô phỏng trao đổi dữ liệu giữa nhiều ô tô (Client) và trung tâm giám sát (Server).

## 1. Chức năng đã triển khai

- **TCP:** Client gửi yêu cầu bảo dưỡng và nhận xác nhận.
- **UDP:** Client gửi dữ liệu cảm biến (tốc độ, nhiệt độ động cơ, nhiên liệu, áp suất lốp).
- **RPC:** Gọi hàm trên Server để tính tốc độ trung bình, mức tiêu thụ nhiên liệu và thời gian di chuyển dự kiến. RPC trong bài được mô phỏng bằng thông điệp yêu cầu/phản hồi JSON qua TCP.
- **Temporary Messaging:** Gửi tin nhắn trực tiếp khi người nhận đang trực tuyến.
- **Persistent Messaging:** Lưu tin nhắn vào `data/messages.json` khi người nhận ngoại tuyến; gửi lại khi họ kết nối.
- **Publish–Subscribe:** Client đăng ký nhận cảnh báo; Server phát cảnh báo cho các Client đã đăng ký.
- **Streaming:** Gửi dữ liệu cảm biến liên tục mỗi giây qua UDP.

## 2. Yêu cầu

- Python 3.9 trở lên.
- Không cần cài thư viện ngoài (chỉ dùng thư viện chuẩn Python).

## 3. Cách chạy trên VS Code

Mở thư mục `Car_Monitoring_System` trong VS Code.

### Bước 1: Chạy Server

Mở Terminal:

```bash
python server/server.py
```

Server sử dụng:
- TCP port `5000`
- UDP port `5001`

### Bước 2: Chạy Client

Mở Terminal thứ hai:

```bash
python client/car_client.py
```

Nhập mã xe, ví dụ `CAR001`.

Mở thêm Terminal thứ ba để chạy Client thứ hai:

```bash
python client/car_client.py
```

Nhập `CAR002`.

> Nếu chạy nhiều máy trong cùng mạng LAN, sửa `SERVER_HOST` trong `client/car_client.py` thành địa chỉ IP LAN của máy chạy Server. Cho phép Python qua tường lửa nếu được hỏi.

## 4. Kịch bản demo đề xuất

1. Chạy Server.
2. Chạy hai Client với mã `CAR001` và `CAR002`.
3. Trên CAR001 chọn `1` để gửi yêu cầu bảo dưỡng (TCP).
4. Chọn `2`, `3`, `4` để thử ba hàm RPC.
5. Trên cả hai xe chọn `5` để đăng ký nhận cảnh báo.
6. Trên CAR001 chọn `8` để phát cảnh báo; CAR002 sẽ nhận được.
7. Trên CAR001 chọn `9` để gửi dữ liệu cảm biến liên tục; quan sát Terminal Server.
8. Thử Temporary: tắt CAR002, trên CAR001 chọn `6` và gửi tin nhắn. Server báo người nhận ngoại tuyến.
9. Thử Persistent: khi CAR002 vẫn tắt, trên CAR001 chọn `7` gửi tin nhắn. Mở lại CAR002 với cùng mã; tin nhắn được gửi khi kết nối lại.

## 5. Giải thích kiểm thử

| Tình huống | Kết quả mong đợi |
|---|---|
| Client và Server cùng hoạt động | TCP, RPC, UDP hoạt động |
| Người nhận trực tuyến | Tin nhắn trực tiếp được chuyển ngay |
| Người nhận ngoại tuyến, Temporary | Không chuyển được, không lưu |
| Người nhận ngoại tuyến, Persistent | Tin nhắn được lưu vào JSON |
| Người nhận kết nối lại | Tin nhắn chờ được chuyển |
| Có nhiều người đăng ký Pub/Sub | Các Client đăng ký nhận cảnh báo |

## 6. Lưu ý kỹ thuật

- Đây là mô hình học tập chạy trong môi trường thử nghiệm, không dùng để điều khiển hoặc giám sát ô tô thật.
- UDP có thể mất gói tin; chương trình không yêu cầu xác nhận từng gói cảm biến.
- Hàng đợi bền vững được lưu trong file JSON để giữ tin nhắn qua lần tắt/chạy lại Server.
- RPC được tự xây dựng theo kiểu request/response qua TCP, không dùng framework RPC chuyên dụng.
- Danh sách người đăng ký Pub/Sub hiện lưu trong bộ nhớ Server; Client cần đăng ký lại sau khi Server khởi động lại.
- Nên dùng dữ liệu mô phỏng, không dùng thông số này để đưa ra kết luận an toàn kỹ thuật cho xe thật.

## 7. Đưa lên GitHub

1. Tạo repository mới trên GitHub, ví dụ `Car-Monitoring-System`.
2. Giải nén thư mục dự án.
3. Mở Terminal tại thư mục dự án và chạy:

```bash
git init
git add .
git commit -m "Initial car monitoring system"
git branch -M main
git remote add origin https://github.com/USERNAME/Car-Monitoring-System.git
git push -u origin main
```

Thay `USERNAME` bằng tên tài khoản GitHub của bạn.
