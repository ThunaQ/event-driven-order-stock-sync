import json
import pika
import psycopg
from producer import siparis_ver, KUYRUK_ADI
import os
from dotenv import load_dotenv

load_dotenv()
DB_URL = f"dbname=siparis_stok_db user=postgres password={os.getenv('DB_PASSWORD')} host=localhost port=5432"

def stok_durumu_yazdir(baslik):
    print(f"\n--- {baslik} ---")
    with psycopg.connect(DB_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT urun_id, urun_ad, stok_adedi FROM urun_stok ORDER BY urun_id;")
            for u in cur.fetchall():
                print(f"Ürün: {u[1]} (ID: {u[0]}) -> Stok: {u[2]}")
            cur.execute("SELECT siparis_id, sube_ad, adet, durum FROM siparisler ORDER BY siparis_id;")
            for s in cur.fetchall():
                print(f"Sipariş #{s[0]} | {s[1]} | Adet: {s[2]} | Durum: {s[3]}")


def yinelenen_mesaj_gonder():
    """Ağ kopması sonrası aynı mesajın RabbitMQ'ya ikinci kez düşmesini simüle eder."""
    with psycopg.connect(DB_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT islem_id, siparis_id, sube_ad, urun_id, adet FROM siparisler ORDER BY siparis_id LIMIT 1;")
            satir = cur.fetchone()

    kopya_mesaj = {
        "islem_id": satir[0],
        "siparis_id": satir[1],
        "sube_ad": satir[2],
        "urun_id": satir[3],
        "adet": satir[4],
    }

    baglanti = pika.BlockingConnection(pika.ConnectionParameters(host="localhost"))
    kanal = baglanti.channel()
    kanal.queue_declare(queue=KUYRUK_ADI, durable=True)
    kanal.basic_publish(
        exchange="",
        routing_key=KUYRUK_ADI,
        body=json.dumps(kopya_mesaj),
        properties=pika.BasicProperties(delivery_mode=2),
    )
    baglanti.close()
    print(f"\n[TEST] Daha önce işlenmiş Sipariş #{satir[1]} mesajı kuyruğa TEKRAR gönderildi!")


if __name__ == "__main__":
    stok_durumu_yazdir("TEST ÖNCESİ DURUM")

    # Senaryo A: Daha önce tamamlanmış bir siparişin mesajını kuyruğa ikinci kez at (Stok düşmemeli!)
    yinelenen_mesaj_gonder()

    # Senaryo B: Stok servisi kapalıyken çevrimdışı şubelerden toplu sipariş gelsin
    # (Mekanik Klavye stoğu 8 kalmıştı; 5 + 6 = 11 adet isteyerek ikincisinin STOK_YETERSIZ olmasını test edelim)
    siparis_ver("Gebze Çevrimdışı Şube (Toplu Senkron)", urun_id=1, adet=5)
    siparis_ver("Derince Şube (Yetersiz Stok Testi)", urun_id=1, adet=6)