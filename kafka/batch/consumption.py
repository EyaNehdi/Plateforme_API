"""Zone consumption : agrégats prêts pour les équipes, calculés sur la zone curated (données contrôlées).

  sales_by_concert  : par jour et par catégorie de place, commandes, billets, CA, taux de remplissage
                      cumulé (billets vendus jusqu'à ce jour / capacité de la salle)
  merch_attach_rate : par jour et par catégorie de place, part des commandes qui ajoutent du merch
  daily_sales       : par jour, ventes + jour férié + villes de concert en vacances scolaires

Seules les commandes payées comptent (PAID, PREPARING, DELIVERED). Logique pure, sans E/S.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from quality import PAID_STATUSES


def paid_lines(orders: DataFrame, items: DataFrame) -> DataFrame:
    paid = orders.filter(F.col("status").isin(PAID_STATUSES)).select("order_id", "sale_date")
    return items.join(paid, "order_id")


def build_sales_by_concert(orders: DataFrame, items: DataFrame, stock: DataFrame) -> DataFrame:
    tickets = paid_lines(orders, items).filter(F.col("item_type") == "TICKET")
    daily = tickets.groupBy("sale_date", "product_id").agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("tickets_sold"),
        F.sum("line_total_cents").alias("revenue_cents"),
    )
    # capacité de la salle pour cette catégorie de place (stock d'un concert : pas d'entrepôt)
    capacity = (stock.filter(F.col("warehouse_id").isNull())
                .select("product_id", F.col("capacity").alias("_capacity")))
    running = Window.partitionBy("product_id").orderBy("sale_date").rowsBetween(Window.unboundedPreceding, 0)
    return (daily.join(capacity, "product_id", "left")
            .withColumn("_sold_to_date", F.sum("tickets_sold").over(running))
            .withColumn("fill_rate",
                        F.when(F.col("_capacity") > 0,
                               F.round(F.least(F.col("_sold_to_date") / F.col("_capacity"), F.lit(1.0)), 4)))
            .select("sale_date", F.col("product_id").cast("string").alias("product_id"),
                    F.col("orders").cast("int"), F.col("tickets_sold").cast("int"),
                    F.col("revenue_cents").cast("long"), "fill_rate"))


def build_merch_attach_rate(orders: DataFrame, items: DataFrame) -> DataFrame:
    lines = paid_lines(orders, items)
    with_merch = (lines.groupBy("order_id")
                  .agg(F.max((F.col("item_type") == "MERCH").cast("int")).alias("_has_merch")))
    tickets = lines.filter(F.col("item_type") == "TICKET").select("sale_date", "product_id", "order_id").distinct()
    return (tickets.join(with_merch, "order_id")
            .groupBy("sale_date", "product_id")
            .agg(F.count(F.lit(1)).alias("orders"), F.sum("_has_merch").alias("orders_with_merch"))
            .select("sale_date", F.col("product_id").cast("string").alias("product_id"),
                    F.col("orders").cast("int"), F.col("orders_with_merch").cast("int"),
                    F.round(F.col("orders_with_merch") / F.col("orders"), 4).alias("attach_rate")))


def build_daily_sales(orders: DataFrame, items: DataFrame, holidays: DataFrame,
                      school_holidays: DataFrame) -> DataFrame:
    paid = orders.filter(F.col("status").isin(PAID_STATUSES))
    per_day = paid.groupBy("sale_date").agg(F.count(F.lit(1)).alias("orders"),
                                            F.sum("total_cents").alias("revenue_cents"))
    units = (paid_lines(orders, items).groupBy("sale_date")
             .agg(F.sum(F.when(F.col("item_type") == "TICKET", F.col("quantity")).otherwise(0)).alias("tickets_sold"),
                  F.sum(F.when(F.col("item_type") == "MERCH", F.col("quantity")).otherwise(0)).alias("merch_units")))
    days = per_day.select("sale_date")
    vacation = (days.join(school_holidays,
                          (days["sale_date"] >= school_holidays["start_date"])
                          & (days["sale_date"] < school_holidays["end_date"]))
                .groupBy("sale_date")
                .agg(F.concat_ws(", ", F.array_sort(F.collect_set("city"))).alias("school_holiday_cities")))
    named = holidays.select(F.col("holiday_date").alias("sale_date"), "holiday_name")
    return (per_day.join(units, "sale_date", "left")
            .join(named, "sale_date", "left")
            .join(vacation, "sale_date", "left")
            .fillna(0, ["tickets_sold", "merch_units"])
            .select("sale_date", F.col("orders").cast("int"), F.col("revenue_cents").cast("long"),
                    F.col("tickets_sold").cast("int"), F.col("merch_units").cast("int"),
                    F.col("holiday_name").isNotNull().alias("is_public_holiday"),
                    "holiday_name", "school_holiday_cities"))
