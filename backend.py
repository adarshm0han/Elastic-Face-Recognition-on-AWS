from __future__ import annotations

import json
import os
import tempfile
import traceback

import boto3
import torch
from PIL import Image
from facenet_pytorch import MTCNN, InceptionResnetV1

REGION = os.getenv("AWS_REGION", "us-west-2")

BUCKET_NAME = "1233380241-in-bucket"
REQ_QUEUE_NAME = "1233380241-req-queue"
RESP_QUEUE_NAME = "1233380241-resp-queue"
DDB_TABLE_NAME = "1233380241-dynamoDB"

MODEL_DIR = "/home/ec2-user/CSE546-SPRING-2026"
DATA_PT = os.path.join(MODEL_DIR, "data.pt")

s3 = boto3.client("s3", region_name=REGION)
sqs = boto3.client("sqs", region_name =REGION)
ddb = boto3.client("dynamodb", region_name =REGION)

REQ_QUEUE_URL = sqs.get_queue_url(QueueName=REQ_QUEUE_NAME)["QueueUrl"]
RESP_QUEUE_URL = sqs.get_queue_url(QueueName=RESP_QUEUE_NAME)["QueueUrl"]

mtcnn = MTCNN(image_size=240, margin = 0, min_face_size=20)
resnet = InceptionResnetV1(pretrained="vggface2").eval()

saved_data=torch.load(DATA_PT, map_location="cpu")
embedding_list= saved_data[0]
name_list = saved_data[1]

def predict_image(local_image_path: str) -> str:
	img = Image.open(local_image_path).convert("RGB")
	face, prob = mtcnn(img, return_prob=True)
	
	if face is None:
		return "UNKNOWN"

	emb = resnet(face.unsqueeze(0)).detach()
	
	dist_list = []
	for emb_db in embedding_list:
		dist = torch.dist(emb, emb_db).item()
		dist_list.append(dist)

	idx_min = dist_list.index(min(dist_list))
	return name_list[idx_min]

def get_cached_result(image_key: str) -> str | None:
	resp = ddb.get_item(
		TableName=DDB_TABLE_NAME,
		Key={"Image": {"S": image_key}},
		ConsistentRead=True,
	)

	item = resp.get("Item")
	if not item:
		return None
	return item["Results"]["S"]

def put_result(image_key: str, prediction: str) -> None:
	ddb.put_item(
		TableName=DDB_TABLE_NAME,
		Item={
			"Image": {"S": image_key},
			"Results": {"S": prediction},
		},
	)

def send_response(request_id: str, prediction: str) -> None:
	body =  json.dumps({
		"request_id": request_id,
		"prediction": prediction,
	})
	sqs.send_message(
		QueueUrl=RESP_QUEUE_URL,
		MessageBody=body,
	)

def process_message(msg: dict) -> None:
	receipt_handle = msg["ReceiptHandle"]
	body = json.loads(msg["Body"])

	request_id = body["request_id"]
	filename = body["filename"]
	image_key = body["image_key"]
	bucket_name = body.get("s3_bucket", BUCKET_NAME)
	
	cached = get_cached_result(image_key)
	if cached is not None:
		send_response(request_id, cached)
		sqs.delete_message(
			QueueUrl=REQ_QUEUE_URL,
			ReceiptHandle=receipt_handle,
		)
		return
	with tempfile.TemporaryDirectory(dir="/home/ec2-user") as tmpdir:
		local_path = os.path.join(tmpdir, filename)
		s3.download_file(bucket_name, filename, local_path)
		prediction = predict_image(local_path)
		put_result(image_key, prediction)
		send_response(request_id, prediction)
	
	sqs.delete_message(
		QueueUrl=REQ_QUEUE_URL,
		ReceiptHandle=receipt_handle,
	)

def main() -> None:
	print("backend.py started", flush=True)
	
	while True:
		response = sqs.receive_message(
			QueueUrl = REQ_QUEUE_URL,
			MaxNumberOfMessages=1,
			WaitTimeSeconds=20,
			VisibilityTimeout=120,
		)

		messages = response.get("Messages", [])
		if not messages:
			continue
		
		for msg in messages:
			try:
				process_message(msg)
			except Exception as e:
				print(f"Error processing message: {e}", flush=True)
				traceback.print_exc()

if __name__ == "__main__":
	main()

