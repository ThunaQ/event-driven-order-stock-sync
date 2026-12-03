# Olay Güdümlü Sipariş ve Stok Entegrasyon Sistemi (Event-Driven Order & Stock Sync)

Şubelerden gelen siparişler ile merkezi depo stok yönetimi arasında **asenkron ve hata toleranslı** veri akışı sağlayan dağıtık servis mimarisi prototipi.

## Mimari Akış

`Şube Siparişi (producer.py)` ➔ `RabbitMQ (Durable Queue)` ➔ `Stok Servisi (consumer.py)` ➔ `PostgreSQL`

## Çözülen Mühendislik Problemleri

* **Servis Bağımsızlığı (Decoupling):** Stok servisi kapalıyken veya bakımda olduğunda şube siparişleri kesintiye uğramaz; mesajlar RabbitMQ diskinde (`durable=True`, `delivery_mode=2`) güvenle bekletilir.
* **Veri Kaybını Önleme (Manual ACK):** Tüketici servis (`consumer.py`), PostgreSQL üzerinde stok düşümünü `COMMIT` etmeden RabbitMQ'ya onay (`basic_ack`) göndermez. İşlem ortasında servis çökse dahi mesaj kaybolmaz.
* **Mükerrer İşlem Koruması (Idempotency):** Her siparişe atanan benzersiz `UUID` (`islem_id`) veritabanında `PRIMARY KEY` kısıtıyla kontrol edilir. Ağ kopması sonucu aynı mesaj kuyruğa tekrar düşse bile stok ikinci kez düşülmez.
* **Eşzamanlılık ve Stok Tutarlılığı:** PostgreSQL satır kilitleme (`SELECT ... FOR UPDATE`) ve `CHECK (stok_adedi >= 0)` kısıtları ile aynı ürüne gelen eşzamanlı taleplerde eksi stoğa düşülmesi engellenir.

## Kurulum ve Çalıştırma

1. Bağımlılıkları yükleyin:
   ```bash
   pip install -r requirements.txt
   ```
2. `.env.example` dosyasını `.env` olarak kopyalayıp PostgreSQL şifrenizi girin.
3. PostgreSQL'de `siparis_stok_db` veritabanını oluşturun ve tabloları kurun:
   ```bash
   python setup_db.py
   ```
4. Stok servisini (Consumer) başlatın:
   ```bash
   python consumer.py
   ```
5. Yeni bir terminalde sipariş üreticisini (Producer) veya kesinti senaryolarını çalıştırın:
   ```bash
   python producer.py
   python test_senaryolari.py
   ```