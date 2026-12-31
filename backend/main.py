
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import psycopg2
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv
from datetime import date
import os

load_dotenv()

app = FastAPI(title="Stock Market API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"]
)


def get_db_connection():
    return psycopg2.connect(
        os.getenv("DATABASE_URL")
    )


@app.get("/")
def home():
    return {"message": "Stock Market API is running"}


@app.get("/symbols")
def get_symbols():

    conn = get_db_connection()

    try:
        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT DISTINCT symbol
                FROM stock_data
                ORDER BY symbol
            """)

            return [row[0] for row in cursor.fetchall()]

    finally:
        conn.close()


@app.get("/stocks")
def get_all_stocks():

    conn = get_db_connection()

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:

            cursor.execute("""
                SELECT *
                FROM stock_data
                ORDER BY date DESC, symbol
            """)

            return cursor.fetchall()

    finally:
        conn.close()


@app.get("/stocks/{symbol}")
def get_stock_data(symbol: str):

    conn = get_db_connection()

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:

            cursor.execute("""
                SELECT *
                FROM stock_data
                WHERE symbol = %s
                ORDER BY date DESC
            """, (symbol.upper(),))

            return cursor.fetchall()

    finally:
        conn.close()


@app.get("/stocks/{symbol}/latest")
def get_latest_stock(symbol: str):

    conn = get_db_connection()

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:

            cursor.execute("""
                SELECT *
                FROM stock_data
                WHERE symbol = %s
                ORDER BY date DESC
                LIMIT 1
            """, (symbol.upper(),))

            result = cursor.fetchone()

            if not result:
                raise HTTPException(
                    status_code=404,
                    detail="Stock data not found"
                )

            return result

    finally:
        conn.close()


@app.get("/stocks/{symbol}/date/{stock_date}")
def get_stock_by_date(symbol: str, stock_date: date):

    conn = get_db_connection()

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cursor:

            cursor.execute("""
                SELECT *
                FROM stock_data
                WHERE symbol = %s AND date = %s
            """, (symbol.upper(), stock_date))

            result = cursor.fetchone()

            if not result:
                raise HTTPException(
                    status_code=404,
                    detail="No stock data found for this date"
                )

            return result

    finally:
        conn.close()
