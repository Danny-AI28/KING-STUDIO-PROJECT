<div align="center">

# 🎮 KING STUDIO DATA PLATFORM
### End-to-End Multi-Cloud Marketing & User Behavior Analytics Pipeline

[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3.x-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.110+-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![AWS S3](https://img.shields.io/badge/AWS%20S3-Data%20Lake-569A31?style=for-the-badge&logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)
[![AWS Redshift](https://img.shields.io/badge/AWS%20Redshift-Data%20Warehouse-8C4FFF?style=for-the-badge&logo=amazonredshift&logoColor=white)](https://aws.amazon.com/redshift/)
[![Azure VM](https://img.shields.io/badge/Azure%20VM-Compute%20Nodes-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white)](https://azure.microsoft.com/)
[![Apache Superset](https://img.shields.io/badge/Apache%20Superset-BI%20Dashboard-20A7C9?style=for-the-badge&logo=apachesuperset&logoColor=white)](https://superset.apache.org/)
[![Grafana](https://img.shields.io/badge/Grafana-Observability-F46800?style=for-the-badge&logo=grafana&logoColor=white)](https://grafana.com/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://www.docker.com/)

*Nền tảng dữ liệu tập trung chuẩn hóa luồng thu hút người dùng (User Acquisition) và hành vi trong game (Product Analytics) cho hệ sinh thái 10 tựa game tại **King Studio**.*

</div>

---

## 📑 Mục lục (Table of Contents)
1. [Bối cảnh & Bài toán nghiệp vụ](#1-bối-cảnh--bài-toán-nghiệp-vụ-business-context)
2. [Kiến trúc hệ thống Multi-Cloud](#2-kiến-trúc-hệ-thống-multi-cloud-system-architecture)
3. [Mô hình dữ liệu Medallion & Data Marts](#3-mô-hình-dữ-liệu-medallion--data-marts)
4. [Hệ thống BI Dashboard & Giám sát vận hành](#4-hệ-thống-bi-dashboard--giám-sát-vận-hành)
5. [Công nghệ sử dụng (Tech Stack)](#5-công-nghệ-sử-dụng-tech-stack)
6. [Cấu trúc dự án (Repository Structure)](#6-cấu-trúc-dự-án-repository-structure)
7. [Hướng dẫn cài đặt & Triển khai chi tiết (All-in-One Setup Guide)](#7-hướng-dẫn-cài-đặt--triển-khai-chi-tiết-all-in-one-setup-guide)
8. [Vận hành tự động (CI/CD, Cron Schedule & FinOps)](#8-vận-hành-tự-động-cicd-cron-schedule--finops)
9. [Kiểm soát chất lượng & Xử lý sự cố (Data Quality & Troubleshooting)](#9-kiểm-soát-chất-lượng--xử-lý-sự-cố-data-quality--troubleshooting)

---

## 1. Bối cảnh & Bài toán nghiệp vụ (Business Context)

**King Studio** vận hành danh mục **10 tựa game mobile** (*Candy Crush Saga, Soda Saga, Pet Rescue Saga, Farm Heroes Saga, Blossom Blast Saga, Bubble Witch 3 Saga, Diamond Diaries Saga, Jelly Saga, Solitaire, Friends Saga*) phủ sóng tại **14 quốc gia**. Trước khi xây dựng nền tảng này, dữ liệu doanh nghiệp gặp 2 điểm nghẽn lớn:

* **Phân mảnh dữ liệu Marketing (User Acquisition):** Đội ngũ UA chạy chiến dịch hằng ngày trên **Meta Ads, TikTok Ads và Google Ads**. Việc tổng hợp chi phí, lượt cài đặt (`Installs`), `CPI` và `ROAS` phải thao tác thủ công rời rạc trên từng Ads Manager.
* **Dữ liệu hành vi phức tạp (Product Analytics):** Sự kiện người chơi từ **Firebase / GA4** (`first_open`, `session_start`, `level_start`, `level_end`, `in_app_purchase`, `ad_impression`...) nằm dưới dạng cấu trúc lồng nhau (`nested JSON/Parquet`), gây khó khăn khi truy vấn phân tích trực tiếp.

### 🎯 Mục tiêu & Vai trò (Data Engineer — Data Platform Team)
Xây dựng hệ thống **ETL/ELT tự động hóa hoàn toàn** theo kiến trúc **Multi-Cloud Med