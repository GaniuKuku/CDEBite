# CDEBite Data Platform

## 1. Project Overview

CDEBite is an on-demand food delivery platform headquartered in Lisbon, Portugal, connecting customers with local restaurants and couriers across Lisbon, Porto, Braga, and Coimbra.

As the platform scales, its operational and commercial data is distributed across multiple independent systems, including a transactional PostgreSQL database, event and telemetry data stored in Amazon S3, and operational and commercial trackers maintained in Google Sheets.

This project focuses on designing and implementing a unified data platform that consolidates these disparate data sources into a centralized, reliable, and analytics-ready environment.

The platform is intended to establish a consistent foundation for business reporting, operational analytics, financial reconciliation, and future data-driven initiatives.

## 2. Business Background

CDEBite's data infrastructure has evolved across independently managed systems without a unified data management and modeling approach. This has created challenges for teams that depend on accurate and consistent information to monitor business performance and make operational decisions.

The key business challenges include:

**Order Profitability:** Finance and operations lack a consolidated view of the actual contribution margin per order. Payment retries, promotional discounts, restaurant commission rates, courier compensation, and customer refunds are maintained across different systems.

**Delivery Performance:** The business lacks sufficient visibility into the factors contributing to delivery delays and cancellations, making it difficult to distinguish between restaurant preparation delays, courier transit times, shift coverage gaps, and peak-hour congestion.

**Marketing Performance:** Marketing teams have limited visibility into promotional effectiveness, customer retention, and the stages at which users abandon the application-to-checkout journey.

**Data Reliability and Reconciliation:** Inconsistent spreadsheet formats, duplicate payment and GPS events, late-arriving data, and changing commercial agreements create reporting discrepancies and increase the effort required to reconcile business information.

## 3. Project Objectives

The primary objective is to design and implement a production-grade unified data platform that integrates CDEBite's transactional, event-driven, and operational data into a centralized analytical environment.

The platform will focus on the following objectives:

- **Unified Data Ingestion:** Establish reliable extraction processes for PostgreSQL, Amazon S3 Parquet datasets, and Google Sheets.
- **Centralized Data Storage:** Implement a structured data lake and data warehouse to consolidate information from the different sources.
- **Data Transformation and Modeling:** Develop standardized, tested, and documented analytical models that support consistent business reporting.
- **Data Quality and Reliability:** Address duplicates, inconsistent formats, nullable fields, late-arriving records, and other source-level data quality challenges.
- **Workflow Orchestration:** Coordinate ingestion, transformation, and validation workflows with appropriate dependency management, retries, and failure notifications.
- **Infrastructure and Deployment Automation:** Apply infrastructure as code, containerization, and CI/CD practices to support reproducible and maintainable deployments.
- **Analytics Enablement:** Provide trusted datasets that enable finance, marketing, and operations teams to make informed business decisions.