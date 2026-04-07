import pandas as pd
from pymongo import MongoClient
from sklearn.linear_model import LinearRegression
import pickle

client = MongoClient("mongodb://mongo:27017")
db = client["iot_db"]

data = list(db.raw_sensor_data.find({}, {"_id": 0}))  # ✅ exclude _id

if len(data) < 10:
    print("Not enough data")
    exit()

print(f"Training on {len(data)} records...")

df = pd.DataFrame(data)
df["hour"] = pd.to_datetime(df["event_time"]).dt.hour

X = df[["humidity", "pressure", "hour"]]
y = df["temperature"]

model = LinearRegression()
model.fit(X, y)

with open("model.pkl", "wb") as f:
    pickle.dump(model, f)

df["predicted_temp"] = model.predict(X)

records = df[["building_id", "predicted_temp"]].to_dict("records")
db.predictions.insert_many(records)
print(f"Model trained and {len(records)} predictions stored!")