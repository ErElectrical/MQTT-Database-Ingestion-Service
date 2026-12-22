import pyodbc
import logging
from config import DB_DSN

logger = logging.getLogger(__name__)

def get_connection():
    """
    Purpose:
    👉 Creates connection with MariaDB using ODBC DSN
    👉 Returns a database connection object

    Returns:
        pyodbc.Connection object OR None if failed
    """

    try:
        conn = pyodbc.connect(f"DSN={DB_DSN}")
        logger.info("✅ Database connection established")
        return conn

    except Exception as e:
        logger.error(f"❌ Failed to connect to database: {e}")
        return None
    

import logging

logger = logging.getLogger(__name__)

def setup_retention(conn, table_main, table_secondary, retention_minutes):
    """
    Creates retention event in DB
    """

    try:
        cursor = conn.cursor()

        cursor.execute("DROP EVENT IF EXISTS ev_delete_old_data;")

        sql = f"""
        CREATE EVENT ev_delete_old_data
        ON SCHEDULE EVERY 30 MINUTE
        STARTS CURRENT_TIMESTAMP
        ON COMPLETION PRESERVE
        ENABLE
        DO
        BEGIN
            DELETE FROM {table_main}
            WHERE Created_At < (NOW() - INTERVAL {retention_minutes} MINUTE)
            LIMIT 10000;

            DELETE FROM {table_secondary}
            WHERE coil_produced_date < (NOW() - INTERVAL {retention_minutes} MINUTE)
            LIMIT 10000;
        END
        """

        cursor.execute(sql)
        conn.commit()

        logger.info(f"✅ Retention event created ({retention_minutes} minutes)")

    except Exception as e:
        logger.error(f"❌ Retention setup failed: {e}")
    
