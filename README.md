# Kafka Node.js Demo Project

Dự án demo kết nối Apache Kafka sử dụng Node.js và thư viện `kafkajs`. Dự án giả lập một luồng truyền nhận sự kiện click của người dùng (`USER_CLICK_EVENT`).

---

## 🛠️ Yêu cầu hệ thống (Prerequisites)
1. **Docker & Docker Compose** (để khởi chạy Kafka broker cục bộ)
2. **Node.js** (v18 trở lên)

---

## 🚀 Hướng dẫn khởi chạy dự án

### Bước 1: Khởi động Kafka & Zookeeper bằng Docker
Chạy lệnh sau tại thư mục dự án để khởi động Kafka và Zookeeper trong nền (background):
```bash
docker compose up -d
```
> Kiểm tra trạng thái container bằng cách chạy `docker compose ps` để đảm bảo cả `kafka` và `zookeeper` đều ở trạng thái `running`.

### Bước 2: Cài đặt các thư viện Node.js
Cài đặt thư viện `kafkajs`:
```bash
npm install
```

### Bước 3: Khởi chạy Consumer (Bộ nhận tin nhắn)
Mở một cửa sổ Terminal mới và chạy Consumer trước để lắng nghe tin nhắn:
```bash
npm run consumer
```

### Bước 4: Khởi chạy Producer (Bộ gửi tin nhắn)
Mở thêm một cửa sổ Terminal khác và chạy Producer để bắt đầu gửi dữ liệu giả lập cứ mỗi 3 giây:
```bash
npm run producer
```

---

## 📊 Mô hình luồng dữ liệu của dự án
1. **Docker Compose** khởi chạy Kafka Broker chạy trên cổng `localhost:9092`.
2. **Producer** (`producer.js`) kết nối đến Kafka và định kỳ đẩy các Object Event dưới định dạng JSON vào Topic `techday-events`. 
   - Sử dụng `key` (ví dụ: `user-group-0`, `user-group-1`...) để Kafka tự động phân phối tin nhắn vào các **Partition** khác nhau một cách đồng đều.
3. **Consumer** (`consumer.js`) tham gia vào nhóm `techday-group` đăng ký nhận tin từ Topic `techday-events` và in thông tin nhận được bao gồm: nội dung Payload, Partition và Offset của tin nhắn.

---

## ❓ Q&A (Các câu hỏi thường gặp)

### 1. Tại sao cần sử dụng `key` khi gửi Message?
* **Trả lời:** Nếu không chỉ định `key`, Kafka sẽ phân phối tin nhắn dạng vòng tròn (Round-Robin) qua các Partition. Nếu chỉ định `key` (ví dụ: `userId`), Kafka bảo đảm tất cả tin nhắn có cùng một `key` sẽ luôn được ghi vào **cùng một Partition** theo đúng thứ tự thời gian. Điều này cực kỳ quan trọng cho các bài toán cần xử lý tuần tự (ví dụ: chuỗi giao dịch tài chính của một tài khoản).

### 2. Sự khác biệt giữa Message Queue truyền thống (như RabbitMQ) và Kafka là gì?
* **Trả lời:**
  * **RabbitMQ**: Sau khi Consumer đọc tin nhắn thành công, tin nhắn đó sẽ bị xoá khỏi hàng đợi (Queue).
  * **Kafka**: Kafka là một "Log lưu trữ". Tin nhắn được ghi cố định xuống đĩa cứng và giữ lại dựa theo cấu hình thời gian (ví dụ: retention time là 7 ngày). Nhiều Consumer Groups khác nhau có thể đọc đi đọc lại cùng một tập tin nhắn đó tại các thời điểm khác nhau nhờ theo dõi giá trị **Offset** độc lập.

### 3. Điều gì xảy ra khi Consumer bị crash?
* **Trả lời:** Nhờ cơ chế lưu vết **Offset** (được quản lý bởi Kafka hoặc lưu tại Consumer Group), khi một Consumer trong Group khởi động lại, nó sẽ gửi truy vấn đến Kafka để lấy offset đã cam kết (committed offset) gần nhất và tiếp tục đọc từ vị trí đó, bảo đảm không bị mất dữ liệu.
