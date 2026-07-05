# Apache Spark Hot Spot Analysis

This project implements spatial hot spot analysis using Apache Spark, Scala, and Spark SQL. It includes Hot Zone Analysis and Hot Cell Analysis on NYC taxi pickup data.

## Features

- Spatial range join between pickup points and query rectangles
- Rectangle hotness calculation based on pickup counts
- Space-time cell generation from taxi pickup records
- Getis-Ord G statistic calculation
- Top hot spot detection using Spark SQL and DataFrames

## Technologies

- Apache Spark 3.4.1
- Scala 2.12
- Spark SQL
- sbt

## Project Structure

```text
src/main/scala/cse512
├── Entrance.scala
├── HotzoneAnalysis.scala
├── HotzoneUtils.scala
├── HotcellAnalysis.scala
└── HotcellUtils.scala