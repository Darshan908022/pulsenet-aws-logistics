import os
import json
import psycopg2
from psycopg2.extras import RealDictCursor

def lambda_handler(event, context):
    query_params = event.get('queryStringParameters') or {}
    blood_type = query_params.get('blood_type')
    city = query_params.get('city')
    
    if not blood_type:
        return {
            'statusCode': 400,
            'headers': { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' },
            'body': json.dumps({'error': 'Missing required query parameter: blood_type'})
        }

    try:
        connection = psycopg2.connect(
            host=os.environ['DB_HOST'],
            database='postgres',
            user=os.environ['DB_USER'],
            password=os.environ['DB_PASSWORD'],
            connect_timeout=5,
            sslmode='require'  
        )
        cursor = connection.cursor(cursor_factory=RealDictCursor)
        
        query = """
            SELECT b.bank_name, b.city, b.contact_number, i.units_available, i.expiry_date 
            FROM blood_inventory i
            JOIN blood_banks b ON i.bank_id = b.bank_id
            WHERE i.blood_type = %s 
              AND i.status = 'Available'
              AND i.units_available > 0
        """
        query_args = [blood_type]
        
        if city:
            query += " AND b.city = %s"
            query_args.append(city)
            
        cursor.execute(query, query_args)
        records = cursor.fetchall()
        
        cursor.close()
        connection.close()
        
        return {
            'statusCode': 200,
            'headers': { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' },
            'body': json.dumps(records, default=str)
        }
        
    except Exception as e:
        print(f"Database Exception Encountered: {str(e)}")
        return {
            'statusCode': 500,
            'headers': { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' },
            'body': json.dumps({'error': 'Internal system failed to fetch search inventory data.'})
        }