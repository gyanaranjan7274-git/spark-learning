from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, DoubleType

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
INPUT_DATE = "20260601"
TARGET_TABLE = "dev_30.fact_order_lifecyle_obt_20260601"
FORMATTED_TS = f"{INPUT_DATE[:4]}-{INPUT_DATE[4:6]}-{INPUT_DATE[6:]}T00:00:00.000+00:00"
PART_MONTH = INPUT_DATE[:6]

# ---------------------------------------------------------------------------
# Reusable expressions
# ---------------------------------------------------------------------------
def revenue_components(prefix: str = "a"):
    p = prefix
    return (
        F.coalesce(F.col(f"{p}.item_revenue_inc_cashback"), F.lit(0))
        + F.coalesce(F.col(f"{p}.shipping_charges"), F.lit(0))
        + F.coalesce(F.col(f"{p}.gift_charges"), F.lit(0))
        + F.coalesce(F.col(f"{p}.cod_charges"), F.lit(0))
        + F.coalesce(F.col(f"{p}.additional_charges"), F.lit(0))
        + F.coalesce(F.col(f"{p}.platform_charges"), F.lit(0))
    )

def net_price(prefix: str = "a"):
    return (
        F.coalesce(F.col(f"{prefix}.item_mrp_value"), F.lit(0))
        - F.coalesce(F.col(f"{prefix}.product_discount"), F.lit(0))
    )

# ---------------------------------------------------------------------------
# Part 1: Prep DataFrames
# ---------------------------------------------------------------------------
df_fact_pps_final = (
    spark.table("bidb.fact_pps")
    .filter(F.to_timestamp("last_modified_on") >= F.to_timestamp(F.lit(FORMATTED_TS)))
    .groupBy("order_group_id")
    .agg(F.collect_set("name_of_instrument").alias("payment_type"))
)

json_schema_oms = ArrayType(
    StructType([
        StructField("coupon", StringType(), True),
        StructField(
            "couponFundingDistributions",
            ArrayType(
                StructType([
                    StructField("type", StringType(), True),
                    StructField("amount", DoubleType(), True),
                ])
            ),
            True,
        ),
    ])
)

df_oms_order_line_final = (
    spark.table("myntra_oms.myntra_oms_order_line")
    .filter(F.col("part_created_on") >= F.lit(PART_MONTH))
    .withColumn("parsed_data", F.from_json(F.col("coupon_codes"), json_schema_oms))
    .select(
        F.col("id").alias("item_id"),
        F.col("parsed_data.coupon").alias("extracted_coupons"),
        F.col("parsed_data.couponFundingDistributions").alias("coupon_funding"),
    )
    .filter(F.col("extracted_coupons").isNotNull())
)

styleplus_user_active = (
    spark.table("styleplus.styleplus_user")
    .filter(F.col("status") == "active")
    .groupBy("uidx")
    .agg(
        F.max("tier_id").alias("tier_id"),
        F.max("status").alias("status"),
    )
)

swcm_omni = (
    spark.table("bidb.seller_warehouse_configuration_mapping")
    .filter(F.col("value") == "OMNI")
)

fact_returns_filtered = (
    spark.table("bidb.fact_returns")
    .filter(
        F.col("return_created_date")
        >= F.date_format(
            F.date_sub(F.to_date(F.lit(INPUT_DATE), "yyyyMMdd"), 30),
            "yyyyMMdd",
        )
    )
    .withColumn(
        "is_refunded_int",
        F.when(F.col("is_refunded").isin("Y", "1"), 1).otherwise(0),
    )
)

# ---------------------------------------------------------------------------
# Part 2: Load + alias source tables
# ---------------------------------------------------------------------------
a = (
    spark.table("bidb.fact_core_item")
    .filter(
        (F.col("order_created_date") >= F.lit(int(INPUT_DATE)))
        & (F.col("platform_id") == 1)
    )
    .alias("a")
)

b = spark.table("dev_ci.cohort_mapping_monthly").alias("b")
c = spark.table("bidb.dim_style").filter(F.col("platform_id") == 1).alias("c")
d = F.broadcast(spark.table("bidb.premiumness_bucket").alias("d"))
e = spark.table("di_aggregates.ma_transaction_by_source_no_lookback").alias("e")
f = spark.table("di_aggregates.session_orders_mapping").alias("f")
g = df_oms_order_line_final.alias("g")
ib = F.broadcast(spark.table("dev_ci.at_bu_mapping_wap").alias("ib"))
w = spark.table("bidb.dim_warehouse").alias("w")
h = df_fact_pps_final.alias("h")
i = styleplus_user_active.alias("i")
j = spark.table("bidb.seller_terms_details_foci_mod").alias("j")
k = spark.table("morpheus_calender.gender").alias("k")
swcm = swcm_omni.alias("swcm")
l = spark.table("bidb.dim_location").alias("l")
m = spark.table("bidb.dim_user_agent").alias("m")
n = F.broadcast(spark.table("bidb.dim_status_master").alias("n"))
fr = fact_returns_filtered.alias("fr")
dl2 = spark.table("fk_scm.priority_city_flag_pincode_level_v2").alias("dl2")

# ---------------------------------------------------------------------------
# Part 3: Join chain
# ---------------------------------------------------------------------------
joined = (
    a
    .join(
        b,
        (F.col("a.order_created_by") == F.col("b.uidx"))
        & (
            F.substring(F.col("a.order_created_date").cast("string"), 1, 6)
            == F.substring(F.col("b.month_start").cast("string"), 1, 6)
        ),
        "left",
    )
    .join(
        c,
        (F.col("a.style_id") == F.col("c.style_id")),
        "left",
    )
    .join(
        d,
        (F.lower(F.col("c.article_type")) == F.lower(F.col("d.article_type")))
        & (F.lower(F.col("c.gender")) == F.lower(F.col("d.gender"))),
        "left",
    )
    .join(
        e,
        (F.col("a.order_id") == F.col("e.order_id"))
        & (F.col("a.order_created_date") == F.col("e.order_created_date")),
        "left",
    )
    .join(f, F.col("a.store_order_id") == F.col("f.store_order_id"), "left")
    .join(g, F.col("a.item_id") == F.col("g.item_id"), "left")
    .join(
        ib,
        (F.col("ib.article_type") == F.col("c.article_type"))
        & (F.col("ib.gender") == F.col("c.gender")),
        "left",
    )
    .join(
        w,
        (F.col("w.warehouse_id") == F.col("a.warehouse_id"))
        & (F.col("w.pincode") == F.col("a.warehouse_pincode")),
        "left",
    )
    .join(h, F.col("a.store_order_id") == F.col("h.order_group_id"), "left")
    .join(i, F.col("a.order_created_by") == F.col("i.uidx"), "left")
    .join(
        j,
        (F.col("a.item_id") == F.col("j.item_id"))
        & (F.col("a.order_created_date") == F.col("j.order_created_date")),
        "left",
    )
    .join(k, F.col("a.order_created_by") == F.col("k.uidx"), "left")
    .join(
        swcm,
        (F.col("swcm.seller_id") == F.col("a.seller_id"))
        & (F.col("swcm.warehouse_id") == F.col("a.warehouse_id"))
        & (F.col("a.order_created_date") >= F.col("swcm.start_date"))
        & (F.col("a.order_created_date") <= F.col("swcm.end_date")),
        "left",
    )
    .join(l, F.col("l.pincode") == F.col("a.zipcode"), "left")
    .join(m, F.col("a.user_agent_id") == F.col("m.user_agent_id"), "left")
    .join(n, F.col("a.item_cancellation_reason_id") == F.col("n.id"), "left")
    .join(fr, F.col("a.item_id") == F.col("fr.item_id"), "left")
    .join(dl2, F.col("a.zipcode") == F.col("dl2.pincode"), "left")
)

# ---------------------------------------------------------------------------
# Part 4: Final projection
# ---------------------------------------------------------------------------
rev_total = revenue_components("a")
net_prc = net_price("a")

result_df = joined.select(
    F.col("a.item_id"),
    F.col("a.order_id"),
    F.col("a.revenue"),
    F.col("a.loyalty_pts_used").alias("loyalty_points_used"),
    F.col("a.product_discount"),
    F.col("a.coupon_discount"),
    F.col("a.order_created_date"),
    F.concat(F.substring(F.col("a.order_created_date").cast("string"), 1, 6), F.lit("01")).alias("month_start"),
    F.col("a.order_created_by"),
    F.col("a.item_mrp_value").alias("item_mrp"),
    F.col("a.is_first_order"),
    F.col("a.tax"),
    F.col("a.brand_type"),
    F.col("a.is_shipped"),
    F.col("a.is_realised"),
    F.col("a.store_order_id"),
    F.col("a.store_attribute"),
    F.col("a.warehouse_pincode").alias("warehouse_zipcode"),
    F.col("a.warehouse_id"),
    F.col("w.warehouse_name"),
    F.col("w.address").alias("warehouse_location"),
    F.col("a.zipcode"),
    F.col("c.style_id"),
    F.col("c.article_type"),
    F.col("c.brand"),
    F.col("b.customer_affluence"),
    F.col("a.final_amount"),
    F.col("a.is_booked"),
    F.col("a.is_rto"),
    F.when(
        F.coalesce(F.col("a.vendor_funding"), F.lit(0))
        > F.coalesce(F.col("a.vendor_funded_trade_discount"), F.lit(0)),
        F.coalesce(F.col("a.vendor_funding"), F.lit(0)),
    )
    .otherwise(F.coalesce(F.col("a.vendor_funded_trade_discount"), F.lit(0)))
    .alias("vendor_funding"),
    F.when(net_prc <= F.col("d.Entry"), F.lit("Entry"))
    .when((net_prc > F.col("d.Entry")) & (net_prc <= F.col("d.Mass")), F.lit("Mass"))
    .when((net_prc > F.col("d.Mass")) & (net_prc <= F.col("d.Mass_premium")), F.lit("Mass_premium"))
    .when((net_prc > F.col("d.Mass_premium")) & (net_prc <= F.col("d.Premium")), F.lit("Premium"))
    .when(net_prc > F.col("d.Premium"), F.lit("BTL"))
    .otherwise(F.lit("PP_Not_Avl"))
    .alias("pp_bucket"),
    F.col("c.myntra_brand_type"),
    F.when(net_prc <= F.col("d.Mass"), F.lit("M2")).otherwise(F.lit("M1")).alias("m1_m2_bucket"),
    F.when(F.col("b.customer_cohort").isNull(), F.lit("NU/BNB"))
    .otherwise(F.col("b.customer_cohort"))
    .alias("customer_cohort"),
    F.when(
        (F.lower(F.col("e.marketing_channel")) == "organic")
        & (F.lower(F.col("e.l0_classification")) == "organic"),
        F.lit("Organic"),
    )
    .when(
        (F.lower(F.col("e.marketing_channel")) == "organic")
        & (F.lower(F.col("e.l0_classification")) == "referral"),
        F.lit("Referral"),
    )
    .when(
        (F.lower(F.col("e.marketing_channel")) == "organic")
        & (F.lower(F.col("e.l0_classification")) == "seo"),
        F.lit("SEO"),
    )
    .otherwise(F.col("e.marketing_channel"))
    .alias("marketing_channel"),
    F.col("f.session_id"),
    F.when(F.col("a.is_first_order") == "Y", F.lit("New Customer"))
    .otherwise(F.lit("Repeat Customer"))
    .alias("customer_pattern"),
    (
        rev_total
        - F.coalesce(F.col("a.cogs"), F.lit(0))
        - F.coalesce(F.col("a.royalty_commission"), F.lit(0))
        - F.col("a.tax")
    )
    / F.when(rev_total == 0, F.lit(None)).otherwise(rev_total)
    .alias("rgm"),
    F.when(F.upper(F.col("swcm.value")) == "OMNI", F.lit("OMNI"))
    .when((F.col("a.brand_type") == "Private") & (F.col("a.seller_type") != ""), F.lit("MFB FBM"))
    .when(F.col("a.brand_type") == "Private", F.lit("MFB"))
    .when((F.col("a.brand_type") == "External") & (F.col("a.seller_type") == "FBM"), F.lit("FBM"))
    .when((F.col("a.brand_type") == "External") & (F.col("a.seller_type") == "PPMP"), F.lit("PPMP"))
    .when(F.col("a.po_type") == "JIT_MARKETPLACE", F.lit("JIT_MARKETPLACE"))
    .when(F.col("a.po_type") == "SMART_JIT", F.lit("SMART_JIT"))
    .otherwise(F.col("a.po_type"))
    .alias("po_type"),
    F.col("g.extracted_coupons"),
    F.when(
        F.col("c.business_unit").isin(
            "MyntraTest",
            "International Brands",
            "Men's Casual",
            "Men's Jeans and Streetwear",
            "NA",
            "Women's Innerwear",
        ),
        F.col("ib.business_unit"),
    )
    .otherwise(F.col("c.business_unit"))
    .alias("business_unit"),
    F.col("c.master_business_unit"),
    F.col("a.payment_method"),
    F.col("h.payment_type"),
    F.col("i.tier_id").alias("insider_tag"),
    F.col("c.style_catalogued_date"),
    F.col("j.commission"),
    F.col("j.fixed_fee"),
    F.col("j.payment_fee"),
    F.col("j.zone"),
    F.col("j.articlelevel"),
    F.col("j.pick_and_pack_fee"),
    F.col("j.gta_charges"),
    F.col("g.coupon_funding"),
    F.when(
        F.datediff(
            F.to_date(F.date_format(F.col("a.customer_promise_datetime"), "yyyyMMdd"), "yyyyMMdd"),
            F.to_date(F.col("a.order_created_date").cast("string"), "yyyyMMdd"),
        )
        == 0,
        F.lit("Same Day (D)"),
    )
    .when(
        F.datediff(
            F.to_date(F.date_format(F.col("a.customer_promise_datetime"), "yyyyMMdd"), "yyyyMMdd"),
            F.to_date(F.col("a.order_created_date").cast("string"), "yyyyMMdd"),
        )
        == 1,
        F.lit("One Day (D+1)"),
    )
    .when(
        F.datediff(
            F.to_date(F.date_format(F.col("a.customer_promise_datetime"), "yyyyMMdd"), "yyyyMMdd"),
            F.to_date(F.col("a.order_created_date").cast("string"), "yyyyMMdd"),
        )
        == 2,
        F.lit("Two Days (D+2)"),
    )
    .when(
        F.datediff(
            F.to_date(F.date_format(F.col("a.customer_promise_datetime"), "yyyyMMdd"), "yyyyMMdd"),
            F.to_date(F.col("a.order_created_date").cast("string"), "yyyyMMdd"),
        )
        == 3,
        F.lit("Three Days (D+3)"),
    )
    .when(
        F.datediff(
            F.to_date(F.date_format(F.col("a.customer_promise_datetime"), "yyyyMMdd"), "yyyyMMdd"),
            F.to_date(F.col("a.order_created_date").cast("string"), "yyyyMMdd"),
        )
        == 4,
        F.lit("Four Days (D+4)"),
    )
    .otherwise(F.lit(">Four Days (>D+4)"))
    .alias("fulfillment_speed"),
    F.col("k.gender"),
    F.when(F.col("l.city_tier") == "Metro", F.lit("Metro"))
    .when(F.col("l.city_tier").isin("Tier 1A", "Tier 1B"), F.lit("Tier 1"))
    .when(F.col("l.city_tier") == "Tier 2", F.lit("Tier 2"))
    .when(F.col("l.city_tier") == "Tier 3 & Others", F.lit("Tier 3 & Others"))
    .otherwise(F.lit("Tier 3 & Others"))
    .alias("city_tier"),
    F.when(F.col("l.statename").isin("CHHATISHGARH", "CHHATTISGARH"), F.lit("EAST"))
    .otherwise(F.col("l.region_name"))
    .alias("region_name"),
    F.col("l.src_city").alias("city"),
    F.when(F.lower(F.col("m.device_channel")) != "mobile-app", F.lit("web"))
    .when(F.lower(F.col("m.os_info")) == "ios", F.lit("ios"))
    .when(F.lower(F.col("m.os_info")) == "android", F.lit("android"))
    .otherwise(F.lit("other"))
    .alias("device_type"),
    F.col("a.order_cancel_date"),
    F.col("n.status_desc").alias("order_cancelled_reason"),
    F.col("a.order_shipped_date"),
    F.col("a.customer_promise_datetime"),
    F.col("a.order_packed_date"),
    F.col("a.order_created_time"),
    F.col("fr.is_refunded_int").alias("is_return"),
    F.col("fr.return_reason"),
    F.when(
        F.col("fr.is_refunded_int") == 1,
        F.coalesce(F.col("a.item_revenue_inc_cashback"), F.lit(0))
        + F.coalesce(F.col("a.gift_charges"), F.lit(0)),
    )
    .otherwise(F.lit(0))
    .alias("returned_gmv"),
    F.when(
        (F.col("a.item_status") == "RTO")
        | (
            (F.col("a.item_status") == "IC")
            & (F.col("a.order_created_date") <= F.col("a.order_shipped_date"))
        ),
        F.coalesce(F.col("a.item_revenue_inc_cashback"), F.lit(0))
        + F.coalesce(F.col("a.shipping_charges"), F.lit(0))
        + F.coalesce(F.col("a.gift_charges"), F.lit(0)),
    )
    .otherwise(F.lit(0))
    .alias("rto_gmv"),
    F.when(
        (F.col("fr.is_refunded_int") == 1) & F.col("fr.exchange_id").isNotNull(),
        F.coalesce(F.col("a.item_revenue_inc_cashback"), F.lit(0))
        + F.coalesce(F.col("a.gift_charges"), F.lit(0)),
    )
    .otherwise(F.lit(0))
    .alias("exchange_gmv"),
    F.col("a.quantity").alias("units"),
    F.when(
        (
            (F.col("a.item_status") == "RTO")
            | ((F.col("a.item_status") == "IC") & (F.col("a.is_shipped") == 1))
        )
        & (F.col("a.order_created_date") <= F.col("a.order_shipped_date")),
        F.col("a.quantity"),
    )
    .otherwise(F.lit(0))
    .alias("rto_unit"),
    F.when(F.col("a.is_exchange").isin(0, 2), F.lit(1)).otherwise(F.lit(0)).alias("is_exchange"),
    F.col("c.subcategory"),
    F.when(
        F.abs(
            F.datediff(
                F.to_date(F.col("a.order_created_date").cast("string"), "yyyyMMdd"),
                F.to_date(F.col("c.style_catalogued_date").cast("string"), "yyyyMMdd"),
            )
        )
        <= 60,
        F.lit(1),
    )
    .otherwise(F.lit(0))
    .alias("new_selection_flag"),
    F.coalesce(F.col("dl2.priority_flag"), F.lit("6. Rest of platform")).alias("city_type"),
    (F.coalesce(F.col("j.toi_discount"), F.lit(0)) + F.coalesce(F.col("j.incentive_discount"), F.lit(0))).alias(
        "incentive"
    ),
    F.when(
        F.lower(F.col("c.brand")).isin("h&m", "max"),
        F.round(F.coalesce(F.col("j.forward_rate"), F.lit(0)) * (1 - F.coalesce(F.col("j.rto_perc"), F.lit(0))), 4),
    )
    .otherwise(
        F.round(
            F.coalesce(F.col("j.forward_logistics_revenue"), F.lit(0))
            * (1 - F.coalesce(F.col("j.rto_perc"), F.lit(0))),
            4,
        )
    )
    .alias("forward_logistics_fee"),
    F.when(
        F.lower(F.col("c.brand")).isin("h&m", "max"),
        F.round(F.coalesce(F.col("j.reverse_rate"), F.lit(0)) * F.coalesce(F.col("j.return_perc"), F.lit(0)), 4),
    )
    .otherwise(
        F.round(
            F.coalesce(F.col("j.reverse_logistics_revenue"), F.lit(0)) * F.coalesce(F.col("j.return_perc"), F.lit(0)),
            4,
        )
    )
    .alias("reverse_logistics_fee"),
)

# ---------------------------------------------------------------------------
# Part 5: Write output
# ---------------------------------------------------------------------------
(
    result_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TARGET_TABLE)
)

display(result_df)
