import json
import pika
import psycopg
import os
from dotenv import load_dotenv

load_dotenv()
DB_URL = f"dbname=siparis_stok_db user=postgres password={os.getenv('DB_PASSWORD')} host=localhost port=5432"

KUYRUK_ADI = "siparis_kuyrugu"


def mesaj_isle(ch, method, properties, body):
    veri = json.loads(body)
    islem_id = veri["islem_id"]
    siparis_id = veri["siparis_id"]
    sube_ad = veri["sube_ad"]
    urun_id = veri["urun_id"]
    adet = veri["adet"]

    with psycopg.connect(DB_URL) as conn:
        with conn.cursor() as cur:
            # 1. Idempotency Kontrolü: Bu islem_id daha önce işlendi mi?
            cur.execute("""
                INSERT INTO islenen_mesajlar (islem_id)
                VALUES (%s)
                ON CONFLICT (islem_id) DO NOTHING
                RETURNING islem_id;
            """, (islem_id,))

            if cur.fetchone() is None:
                print(f"[MÜKERRER ATLANDI] İşlem ID zaten işlenmiş: {islem_id}")
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return

            # 2. İlgili ürünün stok satırını kilitle ve mevcut stoğu oku
            cur.execute("""
                SELECT stok_adedi FROM urun_stok
                WHERE urun_id = %s
                FOR UPDATE;
            """, (urun_id,))
            satir = cur.fetchone()
            mevcut_stok = satir[0] if satir else 0

            if mevcut_stok >= adet:
                # 3. Stok yeterliyse siparişi onayla ve stoktan düş
                yeni_stok = mevcut_stok - adet
                cur.execute("""
                    UPDATE urun_stok SET stok_adedi = %s WHERE urun_id = %s;
                """, (yeni_stok, urun_id))

                cur.execute("""
                    UPDATE siparisler SET durum = 'TAMAMLANDI' WHERE siparis_id = %s;
                """, (siparis_id,))

                print(f"[STOK DÜŞÜLDÜ] Şube: {sube_ad} | Sipariş: {siparis_id} | Kalan Stok: {yeni_stok}")
            else:
                # 4. Stok yetersizse siparişi reddet
                cur.execute("""
                    UPDATE siparisler SET durum = 'STOK_YETERSIZ' WHERE siparis_id = %s;
                """, (siparis_id,))

                print(f"[STOK YETERSİZ] Şube: {sube_ad} | Sipariş: {siparis_id} | İstenen: {adet} | Mevcut: {mevcut_stok}")

        # Blok bittiğinde psycopg değişiklikleri PostgreSQL'e kalıcı yazar (COMMIT)

    # 3. Veritabanı kaydı kesinleştikten SONRA RabbitMQ'ya onay gönder
    ch.basic_ack(delivery_tag=method.delivery_tag)


def dinlemeyi_baslat():
    baglanti = pika.BlockingConnection(pika.ConnectionParameters(host="localhost"))
    kanal = baglanti.channel()
    kanal.queue_declare(queue=KUYRUK_ADI, durable=True)

    # İşçinin aynı anda tek mesaj alıp bitirmeden yenisini çekmemesini sağlar
    kanal.basic_qos(prefetch_count=1)
    kanal.basic_consume(queue=KUYRUK_ADI, on_message_callback=mesaj_isle)

    print("Stok Servisi dinlemede... (Durdurmak için Ctrl + C)")
    kanal.start_consuming()


if __name__ == "__main__":
    dinlemeyi_baslat()