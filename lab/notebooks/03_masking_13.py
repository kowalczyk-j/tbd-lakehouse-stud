import marimo

app = marimo.App(width="medium")


@app.cell
def _():
    import hashlib
    from datetime import date, datetime

    import pandas as pd
    import marimo as mo

    from tbd_lakehouse.lab import engines
    from tbd_lakehouse.lab.engines import duckdb_df, snowflake_df_as, spark_df

    engines.DEMO_ROLES["MARKETING_USER"] = "MARKETING"
    return (
        date,
        datetime,
        duckdb_df,
        hashlib,
        mo,
        pd,
        snowflake_df_as,
        spark_df,
    )


@app.cell
def _(date, datetime, hashlib, pd):
    def _text(val):
        if val is None:
            return None
        try:
            if pd.isna(val):
                return None
        except TypeError:
            pass
        if isinstance(val, datetime):
            val = val.date()
        if isinstance(val, date):
            return val.isoformat()
        return str(val)

    def every_second(val):
        if val is None:
            return None
        return "".join(c if i % 2 == 0 else "*" for i, c in enumerate(str(val)))

    def email_mask(val):
        if val is None:
            return None
        local, _, domain = str(val).partition("@")
        return hashlib.sha256(local.lower().encode()).hexdigest()[:8] + "@" + domain

    def phone_mask(val):
        if val is None:
            return None
        digits = "".join(c for c in str(val) if c.isdigit())
        return "*" * max(len(digits) - 4, 0) + digits[-4:]

    def edge_mask(val):
        if val is None:
            return None
        text = str(val)
        return text[:1] + "*" * max(len(text) - 2, 0) + text[-1:]

    def year_only(val):
        if val is None:
            return None
        if isinstance(val, datetime):
            val = val.date()
        if isinstance(val, date):
            return date(val.year, 1, 1)
        return date(int(str(val)[:4]), 1, 1)

    def ip_mask(val):
        if val is None:
            return None
        a, b, *_ = str(val).split(".")
        return f"{a}.{b}.0.0"

    def card_mask(val):
        return None if val is None else "***"

    def support_name(val):
        return None if val is None else str(val)[:1] + "***"

    def support_email(val):
        if val is None:
            return None
        return "***@" + str(val).split("@", 1)[1]

    customer_fns = {
        "first_name": every_second,
        "last_name": every_second,
        "email": email_mask,
        "phone": phone_mask,
        "date_of_birth": year_only,
        "street": edge_mask,
        "postal_code": edge_mask,
    }
    order_fns = {
        "card_last4": card_mask,
        "ip_address": ip_mask,
        "shipping_street": edge_mask,
        "shipping_postal_code": edge_mask,
    }

    def _frame(df):
        out = df.copy()
        out.columns = [c.lower() for c in out.columns]
        return out

    def verdict(raw, masked, col, fn):
        raw, masked = _frame(raw), _frame(masked)
        key = raw.columns[0]
        both = raw.set_index(key).join(masked.set_index(key), lsuffix="_raw", rsuffix="_masked")
        ok = True
        for _, row in both.iterrows():
            if _text(fn(row[f"{col}_raw"])) != _text(row[f"{col}_masked"]):
                ok = False
                break
        return "PASS" if ok and len(both) else "FAIL"

    return customer_fns, order_fns, support_email, support_name, verdict


@app.cell
def _(mo):
    mo.md("""
    # MARKETING

    Rola widzi wiersze klientów, ale nie identyfikuje osoby.
    `NAME` co drugi znak, `EMAIL` stabilny skrót lokalnej części i jawna domena,
    `PHONE` ostatnie 4 cyfry, `ADDRESS` pierwsza i ostatnia litera,
    `DOB` sam rok, `IP` sieć `a.b.0.0`, `CARD` blokada.
    """)


@app.cell
def _(customer_fns, mo, pd, snowflake_df_as, spark_df, verdict):
    _cols = "customer_id, first_name, last_name, email, phone, date_of_birth, street, postal_code, city, country"
    _sql = f"SELECT {_cols} FROM {{db}}.SILVER.CUSTOMERS_CURRENT ORDER BY customer_id LIMIT 20"
    _raw_sf = snowflake_df_as(_sql.format(db="LAKEHOUSE"), "PII_ADMIN_USER")
    _mkt_sf = snowflake_df_as(_sql.format(db="LAKEHOUSE"), "MARKETING_USER")
    _raw_sp = spark_df(_sql, "PII_ADMIN_USER")
    _mkt_sp = spark_df(_sql, "MARKETING_USER")
    _rows = [
        {"column": col, "snowflake": verdict(_raw_sf, _mkt_sf, col, fn), "spark": verdict(_raw_sp, _mkt_sp, col, fn)}
        for col, fn in customer_fns.items()
    ]
    mo.vstack([
        mo.md("**SILVER.CUSTOMERS_CURRENT**, te same 20 `customer_id`"),
        mo.md("Snowflake, PII_ADMIN_USER"),
        _raw_sf.head(5),
        mo.md("Snowflake, MARKETING_USER"),
        _mkt_sf.head(5),
        mo.md("Spark, PII_ADMIN_USER"),
        _raw_sp.head(5),
        mo.md("Spark, MARKETING_USER"),
        _mkt_sp.head(5),
        pd.DataFrame(_rows),
    ])


@app.cell
def _(mo, order_fns, pd, snowflake_df_as, spark_df, verdict):
    _cols = "order_id, status, card_last4, ip_address, shipping_street, shipping_postal_code, shipping_country"
    _sql = f"SELECT {_cols} FROM {{db}}.SILVER.ORDERS_LATEST ORDER BY order_id LIMIT 20"
    _raw_sf = snowflake_df_as(_sql.format(db="LAKEHOUSE"), "PII_ADMIN_USER")
    _mkt_sf = snowflake_df_as(_sql.format(db="LAKEHOUSE"), "MARKETING_USER")
    _raw_sp = spark_df(_sql, "PII_ADMIN_USER")
    _mkt_sp = spark_df(_sql, "MARKETING_USER")
    _rows = [
        {"column": col, "snowflake": verdict(_raw_sf, _mkt_sf, col, fn), "spark": verdict(_raw_sp, _mkt_sp, col, fn)}
        for col, fn in order_fns.items()
    ]
    mo.vstack([
        mo.md("**SILVER.ORDERS_LATEST**, tagi doszły propagacją z bronze"),
        mo.md("Snowflake, PII_ADMIN_USER"),
        _raw_sf.head(5),
        mo.md("Snowflake, MARKETING_USER"),
        _mkt_sf.head(5),
        mo.md("Spark, PII_ADMIN_USER"),
        _raw_sp.head(5),
        mo.md("Spark, MARKETING_USER"),
        _mkt_sp.head(5),
        pd.DataFrame(_rows),
    ])


@app.cell
def _(mo, snowflake_df_as):
    _mkt = snowflake_df_as(
        "SELECT country, COUNT(*) AS n FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT GROUP BY country ORDER BY country",
        "MARKETING_USER",
    )
    _sup = snowflake_df_as(
        "SELECT country, COUNT(*) AS n FROM LAKEHOUSE.SILVER.CUSTOMERS_CURRENT GROUP BY country ORDER BY country",
        "SUPPORT_USER",
    )
    mo.vstack([
        mo.md(
            """
            **Kto widzi które wiersze.** Polityka `RAP_SUPPORT_COUNTRY` puszcza wiersz, gdy
            `CURRENT_ROLE()` jest na liście (`PII_ADMIN`, `PIPELINE_ADMIN`, `ANALYST`, `ACCOUNTADMIN`, `MARKETING`)
            albo użytkownik ma kraj w `GOVERNANCE.SUPPORT_COUNTRY_MAP`.
            `MARKETING` jest na liście, więc widzi PL, DE i NL. `country` nie ma tagu `PII_TYPE`,
            więc zostaje jawne i da się nim segmentować. `SUPPORT` na liście nie jest:
            `SUPPORT_USER` ma w mapie tylko PL i NL.
            """
        ),
        mo.md("MARKETING_USER"),
        _mkt,
        mo.md("SUPPORT_USER"),
        _sup,
    ])


@app.cell
def _(mo, pd, snowflake_df_as, spark_df, support_email, support_name, verdict):
    _sql = "SELECT customer_id, first_name, email, country FROM {db}.SILVER.CUSTOMERS_CURRENT WHERE country IN ('PL', 'NL') ORDER BY customer_id LIMIT 20"
    _raw = snowflake_df_as(_sql.format(db="LAKEHOUSE"), "PII_ADMIN_USER")
    _sup = snowflake_df_as(_sql.format(db="LAKEHOUSE"), "SUPPORT_USER")
    _raw_sp = spark_df(_sql, "PII_ADMIN_USER")
    _sup_sp = spark_df(_sql, "SUPPORT_USER")
    _check = pd.DataFrame([
        {"column": "first_name", "snowflake": verdict(_raw, _sup, "first_name", support_name), "spark": verdict(_raw_sp, _sup_sp, "first_name", support_name)},
        {"column": "email", "snowflake": verdict(_raw, _sup, "email", support_email), "spark": verdict(_raw_sp, _sup_sp, "email", support_email)},
    ])
    mo.vstack([
        mo.md("**SUPPORT_USER** bez zmian: imię jako pierwsza litera i `***`, email jako `***@domena`, tylko PL i NL."),
        mo.md("Snowflake"),
        _sup.head(5),
        mo.md("Spark"),
        _sup_sp.head(5),
        _check,
    ])


@app.cell
def _(duckdb_df, mo):
    try:
        duckdb_df("SELECT * FROM {db}.SILVER.CUSTOMERS_CURRENT LIMIT 1", "MARKETING_USER")
        out = mo.callout(mo.md("DuckDB odczytał chronioną tabelę."), kind="danger")
    except Exception as e:
        out = mo.callout(mo.md(f"**DuckDB odrzuca SILVER.CUSTOMERS_CURRENT:** `{str(e)[:300]}`"), kind="success")
    out


if __name__ == "__main__":
    app.run()
