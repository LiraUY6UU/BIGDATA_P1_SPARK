import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum

# 1. Jalur Java yang sudah lolos uji
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.10.7-hotspot"

# 2. Jalur Hadoop yang sudah sukses terdeteksi
os.environ["HADOOP_HOME"] = r"C:\hadoop"
sys.path.append(r"C:\hadoop\bin")

# 3. 🔥 TAMBAHKAN BARIS INI UNTUK MENGATASI WINERROR SOCKET (OSError 10038)
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def create_spark_session():
    mongo_uri = "mongodb+srv://lira_admin:password123@cluster0.abcde.mongodb.net/"
    
    return SparkSession.builder \
        .appName("PraktikumBigData_Setup") \
        .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0") \
        .config("spark.mongodb.local.output.uri", mongo_uri) \
        .config("spark.mongodb.remote.output.uri", mongo_uri) \
        .getOrCreate()

# ... sisa kode fungsi main() ke bawah biarkan tetap sama seperti awal ...


def main():
    spark = create_spark_session()
    print("\n[INFO] Apache Spark berhasil berjalan dengan aman!\n")

    data = [
        ("Laptop Asus", "Elektronik", 12000000, 2),
        ("Smartphone", "Elektronik", 5000000, 4),
        ("Kemeja Polos", "Fashion", 200000, 15),
        ("Laptop Asus", "Elektronik", 12000000, 1),
        ("Sepatu Nike", "Fashion", 1200000, 5),
        ("Mouse Gaming", "Elektronik", 400000, 10)
    ]
    
    columns = ["nama_produk", "kategori", "harga", "jumlah_terjual"]
    df = spark.createDataFrame(data, schema=columns)
    df_with_revenue = df.withColumn("total_pendapatan", col("harga") * col("jumlah_terjual"))

    df_agregasi = df_with_revenue.groupBy("kategori").agg(
        sum("jumlah_terjual").alias("total_barang_terjual"),
        sum("total_pendapatan").alias("total_omset")
    )

    print("=== HASIL TABEL AGREGASI SPARK ===")
    df_agregasi.show()

    print("[INFO] Mengirim data hasil agregasi ke MongoDB Atlas...")
    try:
        df_agregasi.write \
            .format("mongodb") \
            .mode("overwrite") \
            .option("database", "db_praktikum") \
            .option("collection", "report_penjualan") \
            .save()
        print("🚀 Sukses! Data telah tersimpan di MongoDB Atlas.")
    except Exception as e:
        print(f"❌ Gagal menyimpan ke MongoDB: {e}")

    spark.stop()

if __name__ == "__main__":
    main()