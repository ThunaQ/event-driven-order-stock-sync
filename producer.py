import json
import uuid
import pika
import psycopg
import os
from dotenv import load_dotenv

load_dotenv()
DB_URL = f"dbname=siparis_stok_db user=postgres password={os.getenv('DB_PASSWORD')} host=localhost port=5432"

KUYRUK_ADI = "siparis_kuyrugu"


def siparis_ver(sube_ad, urun_id, adet):
    # Her sipariş için dünyadaki tüm sistemlerde benzersiz bir işlem kimliği üret
    islem_id = str(uuid.uuid4())

    # 1. Siparişi önce PostgreSQL'e 'KUYRUKTA' durumuyla kaydet
    with psycopg.connect(DB_URL) as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO siparisler (islem_id, sube_ad, urun_id, adet, durum)
                VALUES (%s, %s, %s, %s, 'KUYRUKTA')
                RETURNING siparis_id;
            """, (islem_id, sube_ad, urun_id, adet))
            siparis_id = cur.fetchone()[0]
        conn.commit()

    # 2. RabbitMQ'ya bağlan ve kalıcı kuyruğu tanımla
    baglanti = pika.BlockingConnection(pika.ConnectionParameters(host="localhost"))
    kanal = baglanti.channel()
    kanal.queue_declare(queue=KUYRUK_ADI, durable=True)

    mesaj = {
        "islem_id": islem_id,
        "siparis_id": siparis_id,
        "sube_ad": sube_ad,
        "urun_id": urun_id,
        "adet": adet
    }

    kanal.basic_publish(
        exchange="",
        routing_key=KUYRUK_ADI,
        body=json.dumps(mesaj),
        properties=pika.BasicProperties(
            delivery_mode=2,  # Mesajın kalıcı olmasını sağlar
        )
    )

    baglanti.close()
    print(f"[SİPARİŞ ALINDI] Şube: {sube_ad} | Sipariş ID: {siparis_id} | İşlem ID: {islem_id}")
    return islem_id


if __name__ == "__main__":
    # Stok servisi henüz kapalıyken 2 test siparişi gönderelim
    siparis_ver("İzmit Merkez Şube", urun_id=1, adet=2)
    siparis_ver("Sakarya Kampüs Şube", urun_id=2, adet=1)