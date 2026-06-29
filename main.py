from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import boto3
import uuid
import math
import os  
from datetime import datetime, timezone
from dotenv import load_dotenv  

# Load environment variables from your local .env file
load_dotenv()

app = FastAPI(title="Blood Reservation AWS API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- SECURE AWS CREDENTIALS CONFIGURATION ---
# Reads from your local .env file automatically
AWS_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY")
AWS_SECRET_KEY = os.getenv("AWS_SECRET_KEY")
REGION = os.getenv("REGION", "ap-south-1")

dynamodb = boto3.resource('dynamodb', region_name=REGION, aws_access_key_id=AWS_ACCESS_KEY, aws_secret_access_key=AWS_SECRET_KEY)
table = dynamodb.Table('BloodReservations')

location_client = boto3.client('location', region_name=REGION, aws_access_key_id=AWS_ACCESS_KEY, aws_secret_access_key=AWS_SECRET_KEY)
sns_client = boto3.client('sns', region_name=REGION, aws_access_key_id=AWS_ACCESS_KEY, aws_secret_access_key=AWS_SECRET_KEY)


# --- DATA MODELS (SCHEMAS) ---
class ReservationRequest(BaseModel):
    hospital_name: str
    blood_type: str
    units_requested: int
    latitude: float
    longitude: float

class DonorLocationUpdate(BaseModel):
    donor_id: str
    blood_type: str  
    latitude: float
    longitude: float


# --- GEOSPATIAL HELPER FUNCTIONS ---
def calculate_distance(lat1, lon1, lat2, lon2):
    """Calculates the direct distance between two GPS coordinates in kilometers"""
    lat1, lon1, lat2, lon2 = map(math.radians, [lat1, lon1, lat2, lon2])
    dlat = lat2 - lat1 
    dlon = lon2 - lon1 
    a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
    c = 2 * math.asin(math.sqrt(a)) 
    return c * 6371  # 6371 is the Earth's radius in kilometers


# --- API ROUTES ---
@app.get("/")
def root():
    return {"status": "Online", "project": "PulseNet AWS Blood Logistics Engine"}


# Route 1: Create Blood Reservation Request in DynamoDB
@app.post("/reservations/create")
def create_reservation(request: ReservationRequest):
    try:
        res_id = str(uuid.uuid4())
        reservation_item = {
            'reservation_id': res_id,
            'hospital_name': request.hospital_name,
            'blood_type': request.blood_type.strip(),
            'units_requested': request.units_requested,
            'latitude': str(request.latitude),
            'longitude': str(request.longitude),
            'status': 'PENDING'
        }
        table.put_item(Item=reservation_item)
        return {"message": "Reservation created successfully!", "reservation_id": res_id}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# Route 2: Stream Live Donor Location + Metadata to AWS Tracker
@app.post("/donor/track")
def update_donor_location(data: DonorLocationUpdate):
    try:
        response = location_client.batch_update_device_position(
            TrackerName='DonorTracker',  
            Updates=[
                {
                    'DeviceId': data.donor_id,
                    'Position': [data.longitude, data.latitude],  # AWS Format: [Lon, Lat]
                    'SampleTime': datetime.now(timezone.utc),
                    'PositionProperties': {
                        'blood_type': data.blood_type.strip()  # Metadata attached to geospatial telemetry signal
                    }
                }
            ]
        )
        return {"status": "Location updated successfully", "aws_response": response}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# Route 3: Fetch All Active Donor Locations for the Frontend Map
@app.get("/donors/positions")
def get_all_donor_positions():
    try:
        response = location_client.list_device_positions(TrackerName='DonorTracker')
        return {"active_donors": response.get('Entries', [])}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# Route 4: Advanced Radial Match (Filters by Distance AND Blood Type Compatibility)
@app.get("/reservations/match/{reservation_id}")
def match_nearby_donors(reservation_id: str, radius_km: float = 10.0):
    try:
        # 1. Fetch target hospital coordinates and needed blood group from DynamoDB
        res_response = table.get_item(Key={'reservation_id': reservation_id})
        if 'Item' not in res_response:
            raise HTTPException(status_code=404, detail="Reservation ID not found in database.")
        
        hospital_data = res_response['Item']
        h_lat = float(hospital_data['latitude'])
        h_lon = float(hospital_data['longitude'])
        blood_needed = hospital_data['blood_type']

        # 2. Grab all live tracking points from Amazon Location Service
        tracker_response = location_client.list_device_positions(TrackerName='DonorTracker')
        active_donors = tracker_response.get('Entries', [])

        matched_donors = []

        # 3. Process compatibility matching across distance vectors and metadata fields
        for donor in active_donors:
            d_lon, d_lat = donor['Position']
            
            # Safely extract the blood type metadata from the AWS Position Properties dictionary
            properties = donor.get('PositionProperties', {})
            donor_blood_type = properties.get('blood_type', 'Unknown')
            
            # Calculate spherical math distance range
            distance = calculate_distance(h_lat, h_lon, d_lat, d_lon)
            
            # CRITERIA EVALUATION: Must be within radius range AND blood types must match exactly
            if distance <= radius_km and donor_blood_type.lower() == blood_needed.lower():
                donor_id = donor['DeviceId']
                distance_rounded = round(distance, 2)
                
                matched_donors.append({
                    "donor_id": donor_id,
                    "blood_type": donor_blood_type,
                    "distance_away_km": distance_rounded,
                    "last_ping": donor['SampleTime']
                })

                # --- LIVE EVENT-DRIVEN AWS SNS ALERT ALARM DISPATCH ---
                try:
                    alert_message = (
                        f"CRITICAL ALERT: Urgent {blood_needed} blood request at {hospital_data['hospital_name']}. "
                        f"You are verified at a proximity range of {distance_rounded} km. Please respond immediately!"
                    )
                    
                    # Triggers the actual notification call down to the cloud network infrastructure
                    sns_client.publish(
                        PhoneNumber="+91XXXXXXXXXX",  # Fill with your verified test phone string if out of AWS SNS Sandbox
                        Message=alert_message
                    )
                    print(f"📡 Broadcast successfully published to SNS pipeline: {alert_message}")
                except Exception as sns_err:
                    # Graceful local fallback log tracing for sandboxed/non-verified environment tokens
                    print(f"📡 Broadcast simulated in dev terminal (SNS Sandbox Active): {alert_message}")

        return {
            "hospital": hospital_data['hospital_name'],
            "blood_type_needed": blood_needed,
            "search_radius_configured_km": radius_km,
            "total_matches_found": len(matched_donors),
            "matches": matched_donors
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))