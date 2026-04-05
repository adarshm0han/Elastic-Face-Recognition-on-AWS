from flask import Flask, request, Response
import boto3
import os
import json
import time
import uuid
import threading

REGION = os.getenv("AWS_REGION", "us-west-2")

app = Flask(__name__)

s3 = boto3.client("s3", region_name=REGION)
sqs = boto3.client("sqs", region_name=REGION)

REQ_QUEUE_URL = sqs.get_queue_url(QueueName="1233380241-req-queue")["QueueUrl"]
RESP_QUEUE_URL = sqs.get_queue_url(QueueName="1233380241-resp-queue")["QueueUrl"]

response_cache = {}
cache_lock = threading.Lock()

def filename_stem(filename: str) -> str:
	#to remove extension
	base = os.path.basename(filename)
	stem, _ = os.path.splitext(base)
	return stem

@app.route("/", methods=["POST"])
def handle_request():
	if "inputFile" not in request.files:
		return Response("Missing form field: inputFile", status=400, mimetype="text/plain")
	
	file_obj = request.files["inputFile"]
	if not file_obj.filename or not file_obj:
		return Response("Empty filename", status=400, mimetype="text/plain")
	
	filename = os.path.basename(file_obj.filename)	
	image_key = filename_stem(filename)
	request_id = str(uuid.uuid4())
	
	# storing the image in s3
	s3.upload_fileobj(file_obj, "1233380241-in-bucket", filename)

	# sending metadata to queue
	message_body = json.dumps({
		"request_id": request_id,
		"filename": filename,
		"image_key": image_key,
		"s3_bucket": "1233380241-in-bucket"
	})

	sqs.send_message(
		QueueUrl = REQ_QUEUE_URL,
		MessageBody = message_body
	)

	deadline = time.time() + 600 # waiting for few mins
	
	while time.time() < deadline:
		with cache_lock:
			if request_id in response_cache:
				prediction = response_cache.pop(request_id)
				return Response(f"{image_key}:{prediction}", status=200, mimetype="text/plain")

		response = sqs.receive_message(
			QueueUrl=RESP_QUEUE_URL,
			MaxNumberOfMessages=10,
			WaitTimeSeconds=20,
			VisibilityTimeout=30
		)
		messages = response.get("Messages", [])
		if not messages:
			continue
		
		for msg in messages:
			receipt_handle = msg["ReceiptHandle"]

			try:
				body=json.loads(msg["Body"])
			except Exception:
				# bad message, delete
				sqs.delete_message(
					QueueUrl = RESP_QUEUE_URL,
					ReceiptHandle = receipt_handle,
				)
				continue
			
			resp_request_id = body.get("request_id")
			prediction = body.get("prediction", "UNKNOWN")
	
			if resp_request_id:
				with cache_lock:
					response_cache[resp_request_id] = prediction

			# consume the message only once
			sqs.delete_message(
				QueueUrl = RESP_QUEUE_URL,
				ReceiptHandle = receipt_handle
			)
		
		with cache_lock:
			if request_id in response_cache:
				prediction = response_cache.pop(request_id)
				return Response(f"{image_key}:{prediction}", status = 200, mimetype = "text/plain")
					
	return Response(f"{image_key}:UNKNOWN", status = 504, mimetype = "text/plain")
	
@app.route("/", methods=["GET"])
def health():
	return Response("OK", status=200, mimetype="text/plain")

if __name__ == "__main__":
	app.run(host="0.0.0.0", port=8000, threaded=True)
