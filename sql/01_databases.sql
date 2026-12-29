-- ЭТАП 1. БАЗЫ ДАННЫХ И ОЧИСТКА

CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

DROP VIEW  IF EXISTS data_marts.mv_videostats_mart_daily;
DROP VIEW  IF EXISTS data_marts.v_videostats_mart_daily;
DROP TABLE IF EXISTS data_marts.videostats_mart_daily;

DROP TABLE IF EXISTS storage.videostats_clean;

DROP VIEW  IF EXISTS staging.videostats_valid_view;
DROP VIEW  IF EXISTS staging.videostats_errors_view;
DROP VIEW  IF EXISTS staging.mv_videostats_kafka;
DROP TABLE IF EXISTS staging.videostats_queue;
DROP TABLE IF EXISTS staging.videostats_raw;
DROP TABLE IF EXISTS staging.videostats_errors;
