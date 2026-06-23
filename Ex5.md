# BÀI 5: THỰC HÀNH THIẾT KẾ HỆ THỐNG HƯỚNG SỰ KIỆN VÀ XỬ LÝ ĐƠN HÀNG (CREATIVE/ADVANCED)
## Họ và tên: Vũ Đình Kiên
## Môn học: AI Application

---

### 1. Ý đồ thiết kế quy trình 3 bước (Iterative Event-Driven Architecture)

Quy trình 3 bước này tuân thủ phương pháp thiết kế tịnh tiến từ tư duy lựa chọn hạ tầng, quản trị rủi ro hệ thống cho đến cài đặt mã nguồn an toàn (Robust Implementation):
* **Bước 1 (Lựa chọn Broker - Options & Trade-offs):** Thiết lập một prompt kiến trúc để AI làm rõ ranh giới kỹ thuật giữa Apache Kafka (Log-centric) và RabbitMQ (Smart Broker). Việc này giúp lập trình viên định vị đúng công nghệ dựa trên bài toán lưu trữ và luân chuyển sự kiện (Event Streaming vs Message Queuing).
* **Bước 2 (Kịch bản thảm họa & Chống trùng lặp - What-if Scenario):** Ép hệ thống vào trạng thái lỗi thực tế (Email Service sập 3 tiếng) để phân tích khả năng lưu giữ tin nhắn (Durability) của Broker. Đồng thời, đưa ra giải pháp xử lý tính **Idempotent (Đơn định)** bằng Redis Store để giải quyết bài toán cốt lõi của mọi hệ thống phân tán: "At-least-once delivery" dễ dẫn đến trùng lặp dữ liệu.
* **Bước 3 (Hiện thực hóa mã nguồn an toàn bằng CoT):** Sử dụng tư duy Chain-of-Thought để bóc tách luồng xử lý của Consumer: Nhận Event $\rightarrow$ Check Idempotency trên Redis $\rightarrow$ Gọi Mail Service $\rightarrow$ Khởi chạy Retry $\rightarrow$ Định tuyến sang Dead Letter Queue (DLQ) nếu thảm họa xảy ra.

---

### 2. Nội dung 3 Lượt Prompt được thiết kế

#### Bước 1: Prompt tư vấn và lựa chọn Broker
> "Hãy đóng vai trò là một Principal System Architect. Tôi đang thiết kế kiến trúc hướng sự kiện (Event-Driven Architecture) cho hệ thống SpeedyCart. Khi một đơn hàng hoàn tất, một sự kiện `OrderCompletedEvent` sẽ được phát ra để các dịch vụ phụ (Email Service, Loyalty Service, Warehouse Service) tiêu thụ bất đồng bộ.
> Hãy so sánh chi tiết hai giải pháp Message Broker phổ biến: **Apache Kafka** và **RabbitMQ**. Lập bảng so sánh dựa trên các tiêu chí: Kiến trúc cốt lõi, Hiệu năng (Throughput & Latency), Khả năng mở rộng (Scalability), và Độ tin cậy giữ tin nhắn (Durability). Hãy đưa ra khuyến nghị giải pháp tối ưu cho hệ thống E-commerce."

#### Bước 2: Prompt phân tích kịch bản sập hệ thống (What-if Distributed Scenario)
> "Giả định kịch bản thảm họa sau: Dịch vụ gửi Email (`Email Service`) bị sập nguồn hoàn toàn trong vòng 3 tiếng do sự cố hạ tầng.
> 1. Cho biết tin nhắn `OrderCompletedEvent` trên Broker được chọn ở Bước 1 có bị mất không? Giải thích cơ chế lưu trữ bền vững.
> 2. Khi Email Service hoạt động trở lại, do cơ chế gửi lại của hệ thống phân tán, tin nhắn có thể bị gửi trùng lặp. Làm thế nào để đảm bảo hệ thống chỉ gửi đúng 1 email cho mỗi đơn hàng (Chống trùng lặp - Idempotency)? Hãy đề xuất giải pháp thiết kế sử dụng Redis làm Idempotency Key Store một cách chi tiết."

#### Bước 3: Prompt sinh mã nguồn CoT nâng cao
> "Hãy đóng vai là một Senior Java Backend Developer. Dựa trên giải pháp chống trùng lặp ở Bước 2, hãy viết một class Java Spring Boot Kafka Consumer (`OrderEventListener`) hoàn chỉnh sử dụng Spring Kafka (`@KafkaListener`) và Spring Data Redis (`StringRedisTemplate`).
> **Quy trình thực hiện (Chain-of-thought):**
> Hãy giải thích ngắn gọn bằng tiếng Việt các bước giải thuật logic (Đọc tin nhắn, Check-and-Set khóa Idempotency trên Redis, Gọi Mail, Xử lý lỗi) trước khi viết code.
> **Ràng buộc mã nguồn nghiêm ngặt:**
> 1. Sử dụng Redis để kiểm tra xem `eventId` đã được xử lý chưa (Sử dụng lệnh nguyên tử `setIfAbsent` kèm TTL là 24 giờ). Nếu khóa đã tồn tại, bỏ qua tin nhắn để chống trùng lặp.
> 2. Thiết kế bẫy ngoại lệ và khả năng chịu lỗi (Resilience): Nếu gặp lỗi kết nối với Mail Server, hãy cấu hình cơ chế tự động gửi lại (Retry) tối đa 3 lần. Nếu sau 3 lần vẫn thất bại, tự động chuyển tin nhắn lỗi sang một Topic riêng gọi là Dead Letter Queue (DLQ) để điều tra sau.
> 3. Tích hợp thư viện Lombok `@Slf4j` để ghi log chi tiết cho từng chặng xử lý."

---

### 3. Minh chứng chạy thực tế: Toàn bộ nội dung Log Chat qua 3 lượt liên tiếp

#### 3.1. Lượt phản hồi từ Lượt Prompt 1: So sánh Apache Kafka và RabbitMQ

Chào bạn, dưới đây là bảng so sánh phân tích chuyên sâu giữa Apache Kafka và RabbitMQ để phục vụ kiến trúc hướng sự kiện cho hệ thống SpeedyCart:

| Tiêu chí | Apache Kafka | RabbitMQ |
| :--- | :--- | :--- |
| **Kiến trúc lõi** | **Log-centric (Append-only Log)**. Tin nhắn được lưu vào đĩa cứng như một chuỗi log tuần tự. Consumer tự quản lý vị trí đọc thông qua `Offset`. | **Smart Broker / Dumb Consumer**. Tin nhắn được đẩy vào hàng đợi (Queue) dựa trên các quy tắc định tuyến (Exchange). Tin nhắn bị xóa sau khi Consumer ACK thành công. |
| **Hiệu năng** | **Cực cao (Triệu tin nhắn/giây)**. Tối ưu hóa I/O nhờ cơ chế Zero-copy và ghi đĩa tuần tự. | **Cao (Hàng chục ngàn tin nhắn/giây)**. Độ trễ cực thấp (Microseconds) nhưng giảm hiệu năng nếu Queue bị tích tụ quá nhiều tin nhắn chưa đọc. |
| **Mở rộng (Scalability)** | **Xuất sắc**. Hỗ trợ phân tán, chia nhỏ dữ liệu qua các `Partition`. Dễ dàng scale theo chiều ngang bằng cách thêm Node vào Cluster. | **Trung bình**. Có thể thiết lập Cluster dạng Mirroring/Quorum Queues nhưng việc mở rộng quy mô lớn phức tạp hơn Kafka nhiều. |
| **Độ tin cậy** | **Tuyệt vời**. Tin nhắn được lưu vết lâu dài trên đĩa cứng (ngay cả khi đã đọc xong) theo cấu hình thời gian (Retention Policy). | **Tốt**. Hỗ trợ lưu trữ bền vững (Persistent Messages) xuống đĩa cứng, nhưng cơ chế quản lý Queue phức tạp hơn khi hệ thống gặp thảm họa quá tải. |

> **Khuyến nghị hệ thống:** Với SpeedyCart, **Apache Kafka** là lựa chọn tối ưu cho lõi kiến trúc EDA (Event-Driven Architecture) dài hạn, vì nó không chỉ phân phối sự kiện tức thời mà còn đóng vai trò là một kho lưu trữ lịch sử sự kiện không thể thay đổi (Immutable Event Store), phục vụ tốt cho việc mở rộng các dịch vụ Data Analytics hoặc Event Sourcing sau này.

---

#### 3.2. Lượt phản hồi từ Lượt Prompt 2: Giải pháp xử lý thảm họa và Chống trùng lặp

##### 1. Phân tích kịch bản Email Service sập trong 3 tiếng
Nếu sử dụng **Apache Kafka**, khi Email Service bị sập nguồn trong 3 tiếng, **tin nhắn hoàn toàn KHÔNG bị mất**. 
* **Cơ chế:** Kafka lưu trữ toàn bộ sự kiện đơn hàng một cách bền vững trên đĩa cứng của các Broker. Khi Email Service chết, giá trị `Offset` (vị trí đọc tin nhắn) của nhóm Consumer này trên Kafka sẽ đứng yên. Khi dịch vụ này hồi phục và khởi động lại, nó sẽ tự động kết nối lại với Kafka và tiếp tục tiêu thụ dữ liệu một cách tuần tự từ mốc Offset cũ trước khi sập mà không bỏ sót bất kỳ đơn hàng nào.

##### 2. Giải pháp chống trùng lặp dữ liệu (Idempotency) với Redis Store
Khi hệ thống phân tán hồi phục, cơ chế gửi lại (Retry) từ phía Producer hoặc việc Re-balance của Kafka có thể khiến Consumer nhận lại một tin nhắn `OrderCompletedEvent` đã từng xử lý trước đó. Để chống gửi trùng Email, ta áp dụng mô hình **Idempotent Consumer** sử dụng Redis làm kho lưu trữ tập trung khóa đơn định:



* **Cơ chế thiết kế:** 1. Mỗi sự kiện `OrderCompletedEvent` bắt buộc phải có một định danh duy nhất là `eventId` (UUID).
  2. Khi Consumer nhận được tin nhắn, trước khi gọi Mail Server, nó sẽ thực hiện lệnh nguyên tử `SETNX` (Set if Not Exists) lên Redis với cấu hình: `Key = idempotent:order:email:{eventId}`, `Value = PROCESSING`.
  3. Nếu Redis trả về `1` (True): Nghĩa là sự kiện này chưa từng được xử lý. Consumer tiến hành gọi dịch vụ gửi Email. Sau khi gửi xong, cập nhật trạng thái Key thành `COMPLETED` và đặt thời gian tự hủy (TTL) là 24 giờ để giải phóng RAM.
  4. Nếu Redis trả về `0` (False): Nghĩa là sự kiện này đã hoặc đang được xử lý bởi một tiến trình khác $\rightarrow$ Consumer lập tức `ACK` bỏ qua tin nhắn, chặn đứng hành vi gửi trùng lặp.

---

#### 3.3. Lượt phản hồi từ Lượt Prompt 3: Lập luận CoT và Mã nguồn Java Kafka Consumer hoàn chỉnh

##### Chuỗi lập luận suy nghĩ từng bước (Chain-of-Thought):
1. **Tiếp nhận sự kiện:** Lắng nghe topic `order-completed-events` thông qua `@KafkaListener`.
2. **Kiểm tra trùng lặp (Idempotency Check):** Sử dụng `redisTemplate.opsForValue().setIfAbsent()` để kiểm tra `eventId`. Nếu không thể tạo key $\rightarrow$ Log cảnh báo trùng lặp và kết thúc xử lý sớm.
3. **Thực thi nghiệp vụ chính:** Gọi dịch vụ gửi email trong khối `try-catch`. Nếu thành công, cập nhật trạng thái khóa trên Redis.
4. **Xử lý lỗi hạ tầng & Cấu hình DLQ:** Sử dụng cơ chế `DefaultErrorHandler` của Spring Kafka để cấu hình thử lại (Retry) tối đa 3 lần. Khoảng cách giữa các lần thử lại là 2 giây. Nếu sau 3 lần gọi Mail Server vẫn chết (ví dụ: lỗi mạng), Spring Kafka sẽ tự động bắt lấy ngoại lệ và điều hướng tin nhắn lỗi đó sang một topic cứu hộ mang tên `order-completed-events.DLQ` để bảo vệ hệ thống không bị dừng luồng và giúp kỹ sư vận hành dễ dàng điều tra lỗi.

##### Mã nguồn Java Spring Boot triển khai chuẩn doanh nghiệp:

```java
package com.speedycart.order.listener;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;
import java.time.Duration;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService; // Giả định dịch vụ gửi mail thực tế

    private static final String IDEMPOTENCY_KEY_PREFIX = "idempotent:order:email:";

    /**
     * Lắng nghe sự kiện hoàn tất đơn hàng từ Kafka Cluster.
     * Tích hợp khả năng tự động Retry 3 lần và chuyển hướng sang DLQ nếu thảm họa xảy ra.
     */
    @RetryableTopic(
            attempts = "3", // Thử lại tối đa 3 lần
            backoff = @Backoff(delay = 2000, multiplier = 1.0), // Mỗi lần cách nhau cố định 2 giây
            dltTopicSuffix = ".DLQ", // Hậu tố tạo topic Dead Letter Queue tự động
            include = { java.io.IOException.class, org.springframework.mail.MailException.class } // Chỉ retry khi lỗi hạ tầng mạng/mail
    )
    @KafkaListener(topics = "order-completed-events", groupId = "speedycart-email-group")
    public void onOrderCompleted(@Payload String eventPayload,
                                 @Header("EVENT_ID") String eventId,
                                 @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        
        log.info("[KAFKA CONSUMER] Nhận được sự kiện từ Topic: {} | Event ID: {}", topic, eventId);

        // 1. BƯỚC 1: Kiểm tra tính chống trùng lặp (Idempotency Check) bằng Redis SetNX
        String redisKey = IDEMPOTENCY_KEY_PREFIX + eventId;
        Boolean isFirstTime = redisTemplate.opsForValue().setIfAbsent(redisKey, "PROCESSING", Duration.ofHours(24));

        if (Boolean.FALSE.equals(isFirstTime)) {
            log.warn("[IDEMPOTENCY ALERT] Phát hiện sự kiện trùng lặp! Event ID: {} đã hoặc đang được xử lý. Bỏ qua tin nhắn này.", eventId);
            return; // Chặn đứng hành vi xử lý, không gửi trùng email
        }

        // 2. BƯỚC 2: Thực thi nghiệp vụ chính - Gửi Email cho khách hàng
        try {
            log.info("[EMAIL ROUTING] Đang tiến hành biên dịch và gửi thư điện tử cho đơn hàng của Sự kiện: {}", eventId);
            
            // Gọi tầng nghiệp vụ gửi mail bên ngoài
            emailService.sendConfirmationEmail(eventPayload);
            
            // Cập nhật trạng thái thành công lên Redis
            redisTemplate.opsForValue().set(redisKey, "COMPLETED", Duration.ofHours(24));
            log.info("[EMAIL SUCCESS] Đã gửi thư xác nhận thành công cho Event ID: {}", eventId);
            
        } catch (Exception ex) {
            // Khi xảy ra ngoại lệ, xóa Khóa tạm thời trên Redis để luồng Retry tiếp theo có thể thực thi lại
            redisTemplate.delete(redisKey);
            log.error("[CONSUMER ERROR] Lỗi phát sinh khi gửi Email cho Event ID: {}. Chuẩn bị kích hoạt chuỗi Retry của Spring Kafka...", eventId);
            throw ex; // Ném ngược ngoại lệ để Spring Kafka kích hoạt cơ chế RetryableTopic
        }
    }

    /**
     * HÀM XỬ LÝ DEAD LETTER QUEUE (DLQ)
     * Được kích hoạt tự động sau khi sự kiện đã thử lại đủ 3 lần tại hàm chính nhưng vẫn thất bại hoàn toàn.
     */
    @DltHandler
    public void handleDeadLetterQueue(@Payload String eventPayload,
                                      @Header("EVENT_ID") String eventId,
                                      @Header(KafkaHeaders.RECEIVED_TOPIC) String originalTopic) {
        
        log.error("[DLQ CRITICAL] CẢNH BÁO THẢM HỌA: Sự kiện có Event ID: {} từ Topic gốc: {} " +
                  "đã thất bại hoàn toàn sau 3 lần thử lại hệ thống. Tin nhắn đã bị cô lập vào DLQ để điều tra xử lý thủ công! " +
                  "Nội dung Payload lỗi: {}", eventId, originalTopic, eventPayload);
        
        // Tại đây, bạn có thể viết thêm logic lưu vết vào bảng cảnh báo hoặc gửi thông báo Slack/Telegram cho đội ngũ SRE.
    }
}
