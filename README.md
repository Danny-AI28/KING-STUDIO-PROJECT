# 🎮 KING STUDIO DATA PLATFORM
### 🚀 End-to-End Multi-Cloud Marketing & User Behavior Analytics Pipeline

> 💡 **Tổng quan:** Nền tảng dữ liệu tập trung chuẩn hóa luồng thu hút người dùng (**User Acquisition**) và hành vi trong game (**Product Analytics**) cho hệ sinh thái **10 tựa game mobile** tại **King Studio** — vận hành tự động trên hạ tầng **Multi-Cloud (Azure VM + AWS S3 & Redshift + GCP BigQuery)** với kiến trúc **Asset-Driven Orchestration**.

---

## 📑 Mục lục
1. [🎯 Bối cảnh & Bài toán nghiệp vụ](#1--bối-cảnh--bài-toán-nghiệp-vụ)
2. [🏗️ Kiến trúc hệ thống Multi-Cloud](#2--kiến-trúc-hệ-thống-multi-cloud)
3. [🗄️ Mô hình dữ liệu Medallion & 5 Bảng Gold Marts](#3--mô-hình-dữ-liệu-medallion--5-bảng-gold-marts)
4. [📊 Hệ thống BI Dashboard & Giám sát vận hành](#4--hệ-thống-bi-dashboard--giám-sát-vận-hành)
5. [🛠️ Công nghệ sử dụng (Tech Stack)](#5--công-nghệ-sử-dụng-tech-stack)
6. [📂 Cấu trúc dự án (Repository Structure)](#6--cấu-trúc-dự-án-repository-structure)
7. [⚙️ Hướng dẫn cài đặt (Setup & Configuration)](#7--hướng-dẫn-cài-đặt-setup--configuration)
8. [▶️ Hướng dẫn cách chạy hệ thống (How to Run)](#8--hướng-dẫn-cách-chạy-hệ-thống-how-to-run)
9. [🤖 Vận hành tự động (CI/CD, Cron Schedule & FinOps)](#9--vận-hành-tự-động-cicd-cron-schedule--finops)
10. [🛡️ Kiểm soát chất lượng, SLA & Xử lý sự cố](#10--kiểm-soát-chất-lượng-sla--xử-lý-sự-cố)

---

## 1. 🎯 Bối cảnh & Bài toán nghiệp vụ

**King Studio** vận hành danh mục **10 tựa game mobile** (*Candy Crush Saga, Soda Saga, Pet Rescue Saga, Farm Heroes Saga, Blossom Blast Saga, Bubble Witch 3 Saga, Diamond Diaries Saga, Jelly Saga, Solitaire, Friends Saga*) phủ sóng tại **14 quốc gia**. Trước khi xây dựng nền tảng này, dữ liệu doanh nghiệp gặp 2 điểm nghẽn lớn:

* 📢 **Phân mảnh dữ liệu Marketing (User Acquisition):** Đội ngũ UA chạy chiến dịch hằng ngày trên **Meta Ads, TikTok Ads và Google Ads**. Việc tổng hợp chi phí, lượt cài đặt (`Installs`), `CPI` và `ROAS` phải thao tác thủ công rời rạc trên từng Ads Manager.
* 📱 **Dữ liệu hành vi phức tạp (Product Analytics):** Sự kiện người chơi từ **Firebase / GA4** (`first_open`, `session_start`, `level_start`, `level_end`, `iap_purchase`, `ad_impression`, `ad_reward`, `resource_earn`, `resource_spend`...) lưu trên **BigQuery** dưới dạng cấu trúc lồng nhau (`nested`), gây rào cản khi truy vấn trực tiếp.

### 👨‍💻 Mục tiêu & Vai trò (Data Engineer — Data Platform Team)
Xây dựng hệ thống **ETL/ELT tự động hóa hoàn toàn** theo kiến trúc **Multi-Cloud Medallion**:
1. 🔌 **Thu thập đa nguồn:** Trích xuất dữ liệu quảng cáo từ **Meta / TikTok / Google Ads API** và dữ liệu hành vi **GA4 từ BigQuery** lưu trữ tập trung tại **AWS S3** định dạng Parquet.
2. ⚡ **Xử lý & Chuẩn hóa Asset-Driven:** Điều phối bằng **Apache Airflow 3** (tự động kích hoạt tầng Gold ngay khi dữ liệu tầng Silver hoàn tất), làm sạch qua 3 tầng (**Bronze -> Silver -> Gold**) trên **AWS Redshift** đảm bảo **SLA trước 08:30 AM** mỗi ngày.
3. 📈 **Trực quan hóa & Cảnh báo:** Cung cấp BI Dashboard qua **Apache Superset**, giám sát hạ tầng qua **Prometheus & Grafana**, và gửi cảnh báo lỗi/SLA tức thì qua **Discord Webhook**.

---

## 2. 🏗️ Kiến trúc hệ thống Multi-Cloud

![King Studio Multi-Cloud Data Platform Architecture](images/king-studio-architecture.png)

### ☁️ Phân tách hạ tầng Compute & Storage
Hệ thống tối ưu chi phí và hiệu năng bằng cách tách biệt các node tính toán trên **Microsoft Azure** với lớp lưu trữ/phân tích trên **AWS** và nguồn dữ liệu sự kiện trên **GCP BigQuery**:

| 🧩 Thành phần hạ tầng | ☁️ Nền tảng Cloud | ⚙️ Vai trò & Dịch vụ vận hành |
| :--- | :--- | :--- |
| **Event Source (`GA4 Export`)** | 🟢 **Google Cloud (BigQuery)** | Nguồn dữ liệu sự kiện người chơi (`events_intraday_YYYYMMDD`) được trích xuất bằng Service Account qua `extract.py`. |
| **Compute Node 1 (`jde-project`)** | 🔷 **Microsoft Azure VM** | Vận hành cụm **Apache Airflow 3** (`CeleryExecutor`, `Postgres`, `Redis`, `API Server`, `Scheduler`, `DagProcessor`, `Worker`, `Triggerer`) thực thi toàn bộ pipeline ETL. |
| **Data Lake (`Raw & Staging`)** | 🟠 **AWS S3** | Lưu trữ dữ liệu Parquet phân vùng (`bronze/`, `marketing/`) và kết nối trực tiếp với **Redshift Spectrum** để nạp/truy vấn tốc độ cao. |
| **Data Warehouse (`Medallion DW`)** | 🟣 **AWS Redshift** | Thực thi các tác vụ SQL biến đổi dữ liệu qua 3 tầng `bronze` -> `silver` -> `gold` phục vụ BI toàn công ty. |
| **Compute Node 2 (`monitor-project`)** | 🔷 **Microsoft Azure VM** | Vận hành **Apache Superset** (bản tối ưu tài nguyên `docker-compose.light.yml`, cổng `8088`) và **Prometheus / Grafana** giám sát hạ tầng. |
| **CI/CD & FinOps Automation** | 🐙 **GitHub Actions** | Tự động deploy code khi push lên `main` (`cd.yml`) và tự động bật/tắt 2 VM Azure theo khung giờ làm việc (`vm-schedule.yml`, `start-vm2.yml`). |

---

## 3. 🗄️ Mô hình dữ liệu Medallion & 5 Bảng Gold Marts

Dữ liệu trên **AWS Redshift** được chuẩn hóa qua 3 tầng, đảm bảo tính toàn vẹn, chống trùng lặp (`Idempotent` thông qua cơ chế `Staging + MERGE / DELETE-INSERT` & quản lý `Watermark`) và hoàn tất trước **SLA 08:30 AM**:

| 🏛️ Tầng dữ liệu | 📋 Schema / Bảng chính | 🔍 Đặc tả kỹ thuật & Nghiệp vụ |
| :--- | :--- | :--- |
| **🥉 Bronze (Raw)** | • `bronze.ga4_events` (S3 Spectrum)<br>• `bronze.meta_ads`<br>• `bronze.tiktok_ads`<br>• `bronze.google_ads` | Lưu trữ dữ liệu nguyên bản định dạng Parquet trên **AWS S3** (`Load_bronze.py` quản lý watermark chống nạp trùng) và ánh xạ qua Redshift Spectrum. |
| **🥈 Silver (Clean)** | • **Behavior (11 bảng):** `flat_events`, `first_open`, `session_start`, `user_engagement`, `level_start`, `level_end`, `iap_purchase`, `ad_impression`, `ad_reward`, `resource_earn`, `resource_spend`<br>• **Marketing:** `fact_ad_country_daily`, bảng staging & rollup (`table.sql`, `rollups.sql`) | • **Behavior (`Load_silver.py`):** Làm phẳng dữ liệu nested GA4 (`silver-behavior-flat-event.sql`), ép kiểu số thập phân an toàn và tách thành 10 bảng sự kiện sạch.<br>• **Marketing (`transform.py` & `Load.py`):** Hợp nhất 3 kênh Ads, quy đổi tỷ giá về **USD**, khử trùng lặp và tổng hợp rollup. |
| **🥇 Gold (Data Mart)** | • `gold.ua_roas_daily`<br>• `gold.user_daily`<br>• `gold.game_revenue_reconciliation_daily`<br>• `gold.cohort_roas_d7`<br>• `gold.cost_monitoring` | Xây dựng tự động bởi `mart_builder.py` (kích hoạt qua **Airflow Asset** ngay khi 2 luồng Silver hoàn tất):<br>• **`ua_roas_daily`:** Chi phí, Installs, CPI, ROAS theo ngày/game/quốc gia/kênh.<br>• **`user_daily`:** Chỉ số người chơi (`DAU`, `New Users`, `Sessions`, `Engaged Sessions`, `Levels Won`, `Win Rate`, `IAP/Ad Revenue`, `ARPDAU`).<br>• **`game_revenue_reconciliation_daily`:** Đối soát doanh thu giữa dữ liệu in-game và báo cáo tài chính/store.<br>• **`cohort_roas_d7`:** Phân tích tỷ lệ hoàn vốn quảng cáo theo nhóm người dùng 7 ngày (`D7 ROAS`).<br>• **`cost_monitoring`:** Giám sát ngân sách quảng cáo và cảnh báo biến động chi phí bất thường. |

---

## 4. 📊 Hệ thống BI Dashboard & Giám sát vận hành

### 📈 Apache Superset Dashboards (Cổng `8088`)
Triển khai bằng cấu hình tối ưu nhẹ (`docker-compose.light.yml` & `superset_config_docker_light.py`):
* **📌 Page 1 — Executive & UA Performance (`gold.ua_roas_daily`, `gold.cohort_roas_d7`):** Theo dõi tổng quan chi phí marketing, lượt cài đặt, xu hướng `CPI`, hiệu quả hoàn vốn `ROAS` & `D7 Cohort ROAS` trên 10 tựa game và 14 quốc gia.
* **📌 Page 2 — User Behavior & Monetization (`gold.user_daily`):**
  * **💎 KPI Scorecards:** `Total DAU`, `Total Revenue (USD)`, `ARPDAU`, `Overall Win Rate (%)`.
  * **📉 Engagement Analytics:** Biểu đồ kết hợp (Mixed Chart) phân tích tương quan giữa `DAU` và tổng thời gian trải nghiệm (`Engagement Minutes`).
  * **🔻 Player Journey Funnel:** Phễu chuyển đổi hành vi 4 bước: `Sessions` -> `Engaged Sessions` -> `Levels Started` -> `Levels Won`.
  * **💰 Monetization Breakdown:** So sánh cơ cấu doanh thu giữa **In-App Purchase (IAP)** và **In-Game Ads**, kèm bảng phân tích hiệu suất theo `country_code` và `platform`.

### 🔔 Cảnh báo tự động & Giám sát hạ tầng
* **💬 Discord Alerting (`dags/common/alerts.py`):** Tự động bắn thông báo kèm chi tiết lỗi về kênh Discord thông qua `on_failure_callback` khi bất kỳ task nào thất bại, vi phạm **Data Contract**, hoặc trễ **SLA 08:30 VN**.
* **📡 Prometheus & Grafana:** Theo dõi tài nguyên CPU, RAM, Disk I/O và trạng thái các container Docker trên máy chủ.

---

## 5. 🛠️ Công nghệ sử dụng (Tech Stack)

| 🧱 Phân lớp | 🔧 Công nghệ & Công cụ |
| :--- | :--- |
| **🌐 Data Sources** | Meta Ads API, TikTok Ads API, Google Ads API, Firebase / **Google BigQuery** (GA4 Export) |
| **🎼 Orchestration** | **Apache Airflow 3** (`CeleryExecutor`, `Postgres`, `Redis`, `Asset-triggered Scheduling`) |
| **💾 Data Lake & Warehouse** | **AWS S3** (Parquet, Spectrum), **AWS Redshift** |
| **⚡ Serving API** | **FastAPI**, **Uvicorn**, `psycopg2` Connection Pool (REST API & Swagger `/docs`, port `8000`) |
| **📊 BI & Visualization** | **Apache Superset** (Custom Light Docker Deployment) |
| **🚨 Alerting & Monitoring** | **Discord Webhooks**, **Prometheus**, **Grafana** |
| **☁️ Cloud & Container** | **Microsoft Azure Virtual Machines** (`jde-project`, `monitor-project`), **Docker**, **Docker Compose** |
| **💻 Languages & CI/CD** | **Python** (`pandas`, `boto3`, `psycopg2`, `google-cloud-bigquery`, `requests`), **SQL**, **GitHub Actions** |

---

## 6. 📂 Cấu trúc dự án (Repository Structure)

```text
KING-STUDIO-PROJECT/
├── .github/
│   └── workflows/
│       ├── cd.yml                          # 🚀 CI/CD tự động deploy mã nguồn lên Azure VM
│       ├── vm-schedule.yml                 # ⏰ Lịch bật/tắt tự động VM1 (Airflow Node)
│       └── start-vm2.yml                   # ⏰ Lịch bật/tắt tự động VM2 (Superset & Monitoring Node)
├── api/
│   ├── api.py                              # ⚡ FastAPI REST endpoints (/api/v1/*) truy vấn 5 bảng Gold
│   ├── database.py                         # 🔌 Connection pool (psycopg2) kết nối AWS Redshift (SSL)
│   ├── Dockerfile                          # 🐳 Build image Python 3.12 cho service data-api (:8000)
│   └── requirements.txt                    # 📦 Dependencies FastAPI, Uvicorn, psycopg2-binary, python-dotenv
├── config/
│   ├── airflow.cfg                         # ⚙️ Cấu hình lõi cụm Apache Airflow 3
│   └── jde_behavior_key.json               # 🔐 Google Service Account key (BigQuery GA4)
├── dags/
│   ├── etl_behavior.py                     # 🔄 DAG 1: customer_behavior_etl (GA4 -> S3 Bronze -> Redshift Silver + DQ)
│   ├── etl_marketing.py                    # 🔄 DAG 2: ads_fact_daily (Meta/TikTok/Google Ads -> S3 -> Redshift Silver + DQ)
│   ├── etl_gold_mart.py                    # 🥇 DAG 3: gold_mart_build (Asset-triggered -> 5 bảng Gold + Data Contract + Discord)
│   ├── common/
│   │   └── alerts.py                       # 💬 Helper gửi cảnh báo Discord & on_failure_callback dùng chung
│   ├── customer_behavior/
│   │   ├── extract.py                      # 📥 Trích xuất dữ liệu GA4 từ BigQuery ra Parquet
│   │   ├── Load_bronze.py                  # 📤 Upload Parquet lên S3 Bronze & quản lý watermark
│   │   └── Load_silver.py                  # 🧹 Nạp & kiểm tra chất lượng tầng Silver (Redshift)
│   ├── marketing/
│   │   ├── extect_meta.py                  # 📢 Extract Meta Ads API
│   │   ├── extract_tiktok.py               # 🎵 Extract TikTok Ads API
│   │   ├── extract_gg.py                   # 🔍 Extract Google Ads API
│   │   ├── transform.py                    # ⚙️ Gộp, chuẩn hoá & khử trùng dữ liệu Ads
│   │   ├── Load.py                         # 📤 Nạp S3, staging & rollup Redshift + validate Ads
│   │   └── sql/
│   │       ├── table.sql                   # 🗄️ DDL bảng staging/fact tầng Marketing Silver
│   │       └── rollups.sql                 # 📊 SQL tổng hợp rollup Marketing
│   ├── gold/
│   │   ├── mart_builder.py                 # 🏆 Thực thi SQL Gold, Data Contract & kiểm tra SLA 08:30 VN
│   │   └── sql/
│   │       ├── ua_roas_daily.sql
│   │       ├── user_daily.sql
│   │       ├── game_revenue_reconciliation_daily.sql
│   │       ├── cohort_roas_d7.sql
│   │       └── cost_monitoring.sql
│   └── sql/                                # 🧮 11 script SQL làm phẳng & tách bảng sự kiện GA4 tầng Silver
│       ├── silver-behavior-flat-event.sql
│       ├── first_open.sql
│       ├── session_start.sql
│       ├── user_engagement.sql
│       ├── level_start.sql
│       ├── level_end.sql
│       ├── iap_purchase.sql
│       ├── ad_impression.sql
│       ├── ad_reward.sql
│       ├── resource_earn.sql
│       └── resource_spend.sql
├── data/
│   ├── ga4/archive/                        # 📦 Dữ liệu mẫu events_intraday_YYYYMMDD.parquet
│   ├── raw/                                # 📦 Dữ liệu thô Ads (google.parquet, meta.parquet, tiktok.parquet)
│   └── transform/                          # 📦 Dữ liệu đã chuẩn hóa (fact_ad_country_daily.parquet)
├── images/
│   ├── king-studio-architecture.png        # 🖼️ Sơ đồ kiến trúc tổng thể Multi-Cloud & DevOps/Serving
│   └── medallion-architecture.png          # 🖼️ Sơ đồ kiến trúc dữ liệu Medallion (cũ)
├── logs/                                   # 📝 Nhật ký thực thi của các Airflow DAGs
├── superset/
│   ├── docker-compose.light.yml            # 🐳 Cấu hình chạy Apache Superset bản tối ưu nhẹ
│   └── docker/pythonpath_dev/
│       └── superset_config_docker_light.py # ⚙️ Tùy chỉnh cấu hình Superset Docker
├── docker-compose.yaml                     # 🐳 Khởi chạy cụm Apache Airflow 3 (CeleryExecutor) & FastAPI data-api
├── CUSTOMER_BEHAVIOR_OPTIMIZATION.md       # 📖 Tài liệu chi tiết tối ưu pipeline Customer Behavior
└── README.md                               # 📖 Tài liệu tổng quan & hướng dẫn vận hành toàn hệ thống
```

---

## 7. ⚙️ Hướng dẫn cài đặt (Setup & Configuration)

### 📥 Bước 1: Clone mã nguồn và chuẩn bị môi trường Python
Yêu cầu máy chủ (Ubuntu 22.04+ trên Azure VM hoặc máy local) đã cài sẵn **Docker**, **Docker Compose v2**, và **Python 3.11+**:

```bash
git clone [https://github.com/Danny-AI28/KING-STUDIO-PROJECT.git](https://github.com/Danny-AI28/KING-STUDIO-PROJECT.git)
cd KING-STUDIO-PROJECT

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 🔑 Bước 2: Cấu hình file biến môi trường (`.env`) & Key BigQuery
1. Đặt file Google Service Account key (`jde_behavior_key.json`) vào thư mục `config/` (đảm bảo file này đã được khai báo trong `.gitignore` để không lộ lên Git).
2. Tạo file `.env` tại thư mục gốc của dự án:

```env
# --- 🟠 AWS S3 & IAM ---
AWS_ACCESS_KEY_ID=your_aws_access_key
AWS_SECRET_ACCESS_KEY=your_aws_secret_key
AWS_DEFAULT_REGION=ap-southeast-1
S3_BUCKET_NAME=king-studio-datalake

# --- 🟣 AWS Redshift ---
REDSHIFT_HOST=your-cluster.redshift.amazonaws.com
REDSHIFT_PORT=5439
REDSHIFT_DB=king_studio_dw
REDSHIFT_USER=admin
REDSHIFT_PASSWORD=your_redshift_password
REDSHIFT_IAM_ROLE=arn:aws:iam::123456789012:role/RedshiftS3SpectrumRole

# --- 🟢 GCP BigQuery (GA4) ---
GOOGLE_APPLICATION_CREDENTIALS=/opt/airflow/config/jde_behavior_key.json
GCP_PROJECT_ID=your_gcp_project_id

# --- 📢 Marketing Ads APIs ---
META_ACCESS_TOKEN=your_meta_token
TIKTOK_ACCESS_TOKEN=your_tiktok_token
GOOGLE_ADS_DEVELOPER_TOKEN=your_google_ads_token

# --- 💬 Discord Alerting ---
DISCORD_WEBHOOK_URL=[https://discord.com/api/webhooks/your_webhook_url](https://discord.com/api/webhooks/your_webhook_url)

# --- 🎼 Apache Airflow 3 ---
AIRFLOW_UID=50000
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin
```

---

## 8. ▶️ Hướng dẫn cách chạy hệ thống (How to Run)

### 💻 Cách 1: Khởi chạy cụm Apache Airflow 3 (VM1 hoặc Local)
1. **Khởi tạo database và tài khoản mặc định cho Airflow (chỉ chạy lần đầu tiên):**
   ```bash
   docker compose up airflow-init
   ```
2. **Khởi động toàn bộ cụm Airflow (`API Server`, `Scheduler`, `DagProcessor`, `Worker`, `Triggerer`, `Postgres`, `Redis`):**
   ```bash
   docker compose up -d
   ```
3. **Kiểm tra trạng thái các container:**
   ```bash
   docker compose ps
   ```

### 📊 Cách 2: Khởi chạy Apache Superset bản nhẹ (VM2 hoặc Local)
Di chuyển vào thư mục `superset/` và khởi chạy bằng file compose tối ưu tài nguyên:

```bash
cd superset
docker compose -f docker-compose.light.yml up -d
```

### 🔄 Cách 3: Vận hành các luồng xử lý dữ liệu (Asset-Driven ETL Pipelines)
1. Mở trình duyệt truy cập **Airflow Web UI** tại `http://<IP_VM1>:8080` (hoặc `http://localhost:8080` nếu chạy local) và đăng nhập (`admin` / `admin`).
2. Vào **Admin -> Connections** cấu hình `aws_default` (AWS S3) và `redshift_default` (AWS Redshift).
3. Tại màn hình **DAGs**, bật nút gạt (**Unpause**) cho cả 3 DAG:
   * **`customer_behavior_etl` (`etl_behavior.py`):** Chạy trích xuất GA4 từ BigQuery -> đẩy Parquet lên S3 Bronze (`Load_bronze.py`) -> làm phẳng & tách 11 bảng tầng Silver trên Redshift (`Load_silver.py`) + chạy Data Quality checks.
   * **`ads_fact_daily` (`etl_marketing.py`):** Gọi API Meta/TikTok/Google Ads -> chuẩn hóa & khử trùng (`transform.py`) -> nạp S3 & Redshift Silver (`Load.py`) + validate dữ liệu.
   * **`gold_mart_build` (`etl_gold_mart.py`):** Không cần bấm tay — DAG này sử dụng cơ chế **Airflow Asset Scheduling**, sẽ **tự động kích hoạt** ngay khi cả 2 luồng Silver ở trên cập nhật xong dữ liệu, thực thi `mart_builder.py` để xây dựng **5 bảng Gold**, kiểm tra **Data Contract** và đối chiếu **SLA 08:30 VN**.

### 📈 Cách 4: Xem Dashboard Superset & Theo dõi cảnh báo
1. **Apache Superset (`http://<IP_VM2>:8088`):**
   * Kết nối tới AWS Redshift bằng chuỗi SQLAlchemy:
     `redshift+psycopg2://<REDSHIFT_USER>:<REDSHIFT_PASSWORD>@<REDSHIFT_HOST>:5439/king_studio_dw`
   * Mở Dashboard **King Studio Executive & User Behavior** để phân tích các chỉ số từ 5 bảng tầng `gold`.
2. **Discord Notifications:**
   * Theo dõi kênh Discord đã cấu hình để nhận báo cáo hoàn tất pipeline, cảnh báo lỗi task (`on_failure_callback`) hoặc cảnh báo trễ SLA tự động.

### 🛑 Cách 5: Dừng hệ thống khi không sử dụng
```bash
# Dừng cụm Airflow
docker compose down

# Dừng cụm Superset
cd superset && docker compose -f docker-compose.light.yml down
```

---

## 9. 🤖 Vận hành tự động (CI/CD, Cron Schedule & FinOps)

### 🔐 1. Cấu hình GitHub Secrets
Khai báo các biến bảo mật trong **Settings -> Secrets and variables -> Actions** trên repository GitHub:
* `AZURE_CREDENTIALS`: Chuỗi JSON của Azure Service Principal có quyền `Contributor` trên Resource Group `jdeproject_group`.
* `VM1_HOST`, `VM2_HOST`, `VM_USER`, `VM_SSH_KEY`: Thông tin SSH để workflow `cd.yml` tự động `git pull` và cập nhật container mỗi khi push code mới lên nhánh `main`.

### 💸 2. Lịch bật/tắt máy ảo tối ưu chi phí (FinOps Scheduling)

| 🖥️ Máy ảo (VM) | 🎯 Vai trò | 📄 Workflow quản lý | ☀️ Lịch bật (Giờ VN) | 🌙 Lịch tắt (Giờ VN) |
| :--- | :--- | :--- | :--- | :--- |
| **`jde-project`** | Cụm Apache Airflow 3 | `.github/workflows/vm-schedule.yml` | 05:30 AM (`22:30 UTC`) | 11:00 AM (`04:00 UTC`) |
| **`monitor-project`** | Superset & Grafana | `.github/workflows/start-vm2.yml` | 07:00 AM (`00:00 UTC`) | 11:00 PM (`16:00 UTC`) |

---

## 10. 🛡️ Kiểm soát chất lượng, SLA & Xử lý sự cố

* **📜 Data Contract & SLA 08:30 VN (`mart_builder.py`):** Mọi bảng tầng Gold đều được kiểm tra ràng buộc dữ liệu (không null khóa chính, doanh thu/chi phí không âm, khớp đối soát giữa `game_revenue_reconciliation_daily` và `user_daily`). Nếu pipeline hoàn tất trễ sau **08:30 sáng giờ Việt Nam**, hệ thống tự động gửi cảnh báo SLA qua Discord.
* **🔁 Cơ chế Watermark & Idempotent:** `Load_bronze.py` lưu trạng thái watermark các ngày đã nạp lên S3; tầng Silver & Gold xóa phân vùng ngày đang xử lý trước khi nạp mới từ Staging nên việc chạy lại (`rerun/backfill`) không bao giờ gây trùng lặp dữ liệu.
* **⚠️ Lỗi ép kiểu số thập phân trên Redshift (`Invalid digit, Value ','`):** Toàn bộ SQL làm phẳng dữ liệu ở tầng Silver (`silver-behavior-flat-event.sql`) đã áp dụng `REPLACE(col, ',', '.')::FLOAT8` trước khi tính toán.
* **📉 Lỗi sắp xếp Funnel Chart trên Apache Superset:** Sử dụng **Horizontal Bar Chart** sắp xếp tăng dần theo `step_name` (`1.` -> `4.`) để giữ đúng thứ tự hành trình người chơi (`Sessions` -> `Engaged Sessions` -> `Levels Started` -> `Levels Won`) thay vì dùng widget Funnel mặc định của ECharts.