import psycopg
import os
from dotenv import load_dotenv

load_dotenv()
DB_URL = f"dbname=siparis_stok_db user=postgres password={os.getenv('DB_PASSWORD')} host=localhost port=5432"


def veritabani_kur():
    with psycopg.connect(DB_URL) as conn:
        with conn.cursor() as cur:
            # 1. Ürün ve Stok Tablosu
            cur.execute("""
                CREATE TABLE IF NOT EXISTS urun_stok (
                    urun_id SERIAL PRIMARY KEY,
                    urun_ad VARCHAR(100) NOT NULL,
                    stok_adedi INT NOT NULL CHECK (stok_adedi >= 0)
                );
            """)

            # 2. Siparişler Tablosu
            cur.execute("""
                CREATE TABLE IF NOT EXISTS siparisler (
                    siparis_id SERIAL PRIMARY KEY,
                    islem_id VARCHAR(64) UNIQUE NOT NULL,
                    sube_ad VARCHAR(100) NOT NULL,
                    urun_id INT NOT NULL REFERENCES urun_stok(urun_id),
                    adet INT NOT NULL CHECK (adet > 0),
                    durum VARCHAR(20) NOT NULL DEFAULT 'KUYRUKTA',
                    olusturulma_tarihi TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS islenen_mesajlar (
                    islem_id VARCHAR(64) PRIMARY KEY,
                    olusturulma_tarihi TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)

            # Başlangıç test ürünlerini ekle
            cur.execute("""
                INSERT INTO urun_stok (urun_id, urun_ad, stok_adedi)
                VALUES (1, 'Mekanik Klavye', 10), (2, '27 İnç Monitör', 5)
                ON CONFLICT (urun_id) DO NOTHING;
            """)

        conn.commit()
    print("Tablolar ve başlangıç stokları başarıyla oluşturuldu.")


if __name__ == "__main__":
    veritabani_kur()