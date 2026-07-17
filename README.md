# ETL Pipeline Design: E-Commerce Orders

## 1. Overview
Pipeline ini dirancang untuk memproses data transaksi e-commerce harian secara otomatis dan terstruktur. Tujuan utamanya adalah membersihkan data mentah yang memiliki berbagai masalah kualitas (duplikasi, nilai hilang, format tidak konsisten, dan nilai negatif), lalu mentransformasikannya menjadi format standar yang siap untuk analisis bisnis. Hasil akhirnya adalah data bersih dan ringkasan laporan agregat yang dapat digunakan oleh tim bisnis atau data analyst.

## 2. Extract
- Sumber: Data diekstrak dari dua file CSV lokal:

    - raw_orders.csv – berisi data transaksi harian.

    - raw_products.csv – berisi data referensi produk (digunakan untuk validasi/join opsional).

- Format: CSV (Comma-Separated Values) dengan header.

- Volume:

    - raw_orders.csv: 130 baris data transaksi (termasuk duplikat dan error).

    - Ukuran file kecil (kisaran KB), cocok untuk pipeline batch harian.

## 3. Transform
Proses transformasi dilakukan secara berurutan dengan langkah-langkah berikut:

- Langkah 1: Menghapus Duplikat
  - Penjelasan: Data transaksi sering memiliki duplikat akibat pengiriman berulang atau kesalahan sistem. Duplikat dihapus menggunakan metode drop_duplicates() untuk memastikan setiap order hanya diproses sekali.
  Hasil: 10 baris duplikat dihapus.

- Langkah 2: Menghapus Harga Negatif
  - Penjelasan: Harga total tidak mungkin bernilai negatif dalam bisnis nyata. Nilai negatif mengindikasikan kesalahan input atau data korup, sehingga baris tersebut dibuang.
  Hasil: 5 baris dengan harga negatif dihapus.

- Langkah 3: Mengisi Nilai Hilang (Missing Values)
  - Penjelasan: Kolom customer_email diisi dengan placeholder unknown@placeholder.com untuk menjaga integritas data pelanggan.
      Kolom total_harga diisi dengan nilai median dari seluruh data agar tidak mengganggu distribusi statistik.
  Hasil: Tidak ada missing value setelah langkah ini.

- Langkah 4: Standarisasi Format Tanggal
  - Penjelasan: Data tanggal memiliki beragam format (DD/MM/YYYY, YYYY-MM-DD, Jun 03, 2024, dll.). Konversi ke tipe datetime menggunakan pd.to_datetime(..., format='mixed') memudahkan analisis waktu (agregasi bulanan, tren, dll.).

- Langkah 5: Standarisasi Teks (Kota & Channel)
  - Penjelasan: Nilai kota dan channel memiliki inkonsistensi kapitalisasi dan spasi (contoh: surabaya, SURABAYA, marketplace, MOBILE_APP). Dilakukan strip(), title() untuk kota, dan lower() + replace() untuk channel agar seragam.

- Langkah 6: Penambahan Kolom Baru
  - Penjelasan:
      bulan – diekstrak dari tanggal_order untuk analisis musiman.
  
      kategori_harga – dibuat berdasarkan nilai total_harga (kecil: < 500rb, sedang: 500rb–2jt, besar: > 2jt) untuk segmentasi pelanggan.

## 4. Load
- Tujuan: Data bersih disimpan kembali ke dalam file CSV lokal (simulasi data warehouse).

- Format output:

  orders_clean.csv – berisi seluruh data transaksi yang sudah dibersihkan dan ditambah kolom baru (110 baris).
  
  summary_report.csv – laporan agregat per kategori produk (total order, total revenue, rata-rata revenue).

## 5. Orchestration
- Tool: Apache Airflow (simulasi dijalankan melalui script orchestrator.py dengan konsep task dependency, retry, dan logging).

- Schedule: Dijadwalkan berjalan setiap hari jam 6 pagi (0 6 * * * dalam notasi cron) untuk memproses data transaksi hari sebelumnya.

- DAG flow:
  extract → transform → validate → load → report → notify

    validate bertindak sebagai quality gate: jika gagal, pipeline berhenti dan data kotor tidak diload.

![Alt text](DE-ORCHESTRA.drawio.png)
## 6. Error Handling
- Skenario 1: File Sumber Tidak Ditemukan
    Penanganan: Task extract akan melempar FileNotFoundError dan memicu retry mechanism (maksimal 3 kali percobaan dengan jeda eksponensial) sebelum pipeline dinyatakan gagal.

- Skenario 2: Validasi Data Gagal
    Penanganan: Jika setelah transformasi masih ada duplikat, null, harga negatif, atau format tanggal tidak sesuai, task validate akan menghentikan pipeline dan data tidak diload ke orders_clean.csv (mencegah data kotor masuk ke warehouse).

## 7. Monitoring
- Bagaimana cara tahu pipeline sukses?

    - Setiap task mencatat log ke pipeline_log.txt dengan status RUNNING, SUCCESS, atau FAILED.
    
    - Task notify akan mencetak ringkasan notifikasi yang berisi jumlah order, total revenue, dan file output yang dihasilkan.
    
    - Total waktu eksekusi dicatat di log akhir.

- Bagaimana cara tahu data berkualitas?

  Task validate menjalankan 4 quality checks:
    
    - Tidak ada duplikat
    - Tidak ada null value
    - Tidak ada harga negatif
    - Tipe data tanggal_order adalah datetime
    Semua check harus PASSED agar pipeline melanjutkan ke tahap load. Jika ada yang gagal, pipeline berhenti dan notifikasi error dikirim.
