from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
import duckdb
import os
from datetime import datetime, timedelta
from typing import Optional

app = FastAPI(title="DuckDB Iceberg API")

# Enable CORS for Grafana
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

WAREHOUSE_PATH = os.getenv("WAREHOUSE_PATH", "/data/warehouse")

def get_connection():
    con = duckdb.connect(database=':memory:')
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    return con

@app.get("/")
def root():
    return {"status": "DuckDB API is running", "warehouse": WAREHOUSE_PATH}

@app.get("/health")
def health():
    try:
        con = get_connection()
        result = con.execute(f"SELECT COUNT(*) FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')").fetchone()
        con.close()
        return {"status": "healthy", "total_records": result[0]}
    except Exception as e:
        return {"status": "error", "message": str(e)}

@app.get("/metrics/total_orders")
def total_orders():
    """Total number of orders"""
    try:
        con = get_connection()
        result = con.execute(f"""
            SELECT COUNT(*) as total_orders
            FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')
        """).fetchdf()
        con.close()
        return result.to_dict(orient='records')
    except Exception as e:
        return {"error": str(e)}

@app.get("/metrics/total_revenue")
def total_revenue():
    """Total revenue"""
    try:
        con = get_connection()
        result = con.execute(f"""
            SELECT SUM(quantity * price_per_unit) as total_revenue
            FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')
        """).fetchdf()
        con.close()
        return result.to_dict(orient='records')
    except Exception as e:
        return {"error": str(e)}

@app.get("/metrics/orders_by_category")
def orders_by_category():
    """Orders grouped by category"""
    try:
        con = get_connection()
        result = con.execute(f"""
            SELECT 
                category,
                COUNT(*) as order_count,
                SUM(quantity * price_per_unit) as revenue
            FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')
            GROUP BY category
            ORDER BY revenue DESC
        """).fetchdf()
        con.close()
        return result.to_dict(orient='records')
    except Exception as e:
        return {"error": str(e)}

@app.get("/metrics/hourly_orders")
def hourly_orders(hours: int = Query(24, description="Number of hours to look back")):
    """Hourly order trends"""
    try:
        con = get_connection()
        result = con.execute(f"""
            SELECT 
                DATE_TRUNC('hour', timestamp) as hour,
                COUNT(*) as orders,
                SUM(quantity * price_per_unit) as revenue
            FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')
            WHERE timestamp >= NOW() - INTERVAL '{hours} hours'
            GROUP BY hour
            ORDER BY hour ASC
        """).fetchdf()
        con.close()
        
        # Convert timestamp to ISO format for Grafana
        result['hour'] = result['hour'].dt.strftime('%Y-%m-%dT%H:%M:%S')
        return result.to_dict(orient='records')
    except Exception as e:
        return {"error": str(e)}

@app.get("/metrics/top_products")
def top_products(limit: int = Query(10, description="Number of products")):
    """Top selling products"""
    try:
        con = get_connection()
        result = con.execute(f"""
            SELECT 
                product_name,
                COUNT(*) as order_count,
                SUM(quantity) as total_quantity,
                SUM(quantity * price_per_unit) as revenue
            FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')
            GROUP BY product_name
            ORDER BY revenue DESC
            LIMIT {limit}
        """).fetchdf()
        con.close()
        return result.to_dict(orient='records')
    except Exception as e:
        return {"error": str(e)}

@app.get("/metrics/payment_methods")
def payment_methods():
    """Payment method distribution"""
    try:
        con = get_connection()
        result = con.execute(f"""
            SELECT 
                payment_method,
                COUNT(*) as count,
                SUM(quantity * price_per_unit) as revenue
            FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')
            GROUP BY payment_method
            ORDER BY count DESC
        """).fetchdf()
        con.close()
        return result.to_dict(orient='records')
    except Exception as e:
        return {"error": str(e)}

@app.get("/metrics/orders_by_status")
def orders_by_status():
    """Orders by status"""
    try:
        con = get_connection()
        result = con.execute(f"""
            SELECT 
                status,
                COUNT(*) as count
            FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')
            GROUP BY status
            ORDER BY count DESC
        """).fetchdf()
        con.close()
        return result.to_dict(orient='records')
    except Exception as e:
        return {"error": str(e)}

@app.get("/metrics/recent_orders")
def recent_orders(limit: int = Query(100, description="Number of orders")):
    """Most recent orders"""
    try:
        con = get_connection()
        result = con.execute(f"""
            SELECT *
            FROM read_parquet('{WAREHOUSE_PATH}/order_lines/data/**/*.parquet')
            ORDER BY timestamp DESC
            LIMIT {limit}
        """).fetchdf()
        con.close()
        
        # Convert timestamp to string for JSON serialization
        result['timestamp'] = result['timestamp'].dt.strftime('%Y-%m-%dT%H:%M:%S')
        return result.to_dict(orient='records')
    except Exception as e:
        return {"error": str(e)}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)