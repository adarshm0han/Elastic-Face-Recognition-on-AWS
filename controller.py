import os
import time
from typing import List, Dict

import boto3

REGION = os.getenv("AWS_REGION", "us-west-2")

REQ_QUEUE_NAME = "1233380241-req-queue"
AMI_ID = "ami-0d7961415a7420918"
INSTANCE_TYPE = "t3.micro"
KEY_NAME = "cse546-key"
APP_SECURITY_GROUP_ID = "sg-00b4f8c6408fc0931"
SUBNET_ID = "subnet-0f0e61475d50d1e81"

MAX_APP_INSTANCES = 15
POLL_INTERVAL = 1

ec2 = boto3.client("ec2", region_name=REGION)
sqs = boto3.client("sqs", region_name=REGION)

REQ_QUEUE_URL = sqs.get_queue_url(QueueName=REQ_QUEUE_NAME)["QueueUrl"]

def get_queue_load() -> int:
	attrs = sqs.get_queue_attributes(
		QueueUrl=REQ_QUEUE_URL,
		AttributeNames=[
			"ApproximateNumberOfMessages",
			"ApproximateNumberOfMessagesNotVisible",
		],
	)["Attributes"]
	
	visible = int(attrs.get("ApproximateNumberOfMessages", "0"))
	inflight = int(attrs.get("ApproximateNumberOfMessagesNotVisible", "0"))
	return visible + inflight

def list_app_instances() -> List[Dict]:
	resp = ec2.describe_instances(
		Filters=[
			{"Name": "instance-state-name", "Values": ["pending", "running", "stopping", "stopped"]},
		]
	)
	
	instances = []
	for reservation in resp["Reservations"]:
		for inst in reservation["Instances"]:
			tags={t["Key"]: t["Value"] for t in inst.get("Tags", [])}
			name = tags.get("Name", "")
			if name.startswith("app-tier-instance-"):
				instances.append(inst)
	return instances

def extract_instance_number(instance: Dict) -> int:
	tags = {t["Key"]: t["Value"] for t in instance.get("Tags", [])}
	name = tags.get("Name", "")
	try:
		return int(name.split("-")[-1])
	except Exception:
		return 10**9

def running_or_pending(instances: List[Dict]) -> List[Dict]:
	result = []
	for i in instances:
		if i["State"]["Name"] == "running" or i["State"]["Name"] == "pending":
			result.append(i)
	return result

def stopped_instances(instances: List[Dict]) -> List[Dict]:
	result = []
	for i in instances:
		if i["State"]["Name"] == "stopped":
			result.append(i)
	return result

def running_instances(instances: List[Dict]) -> List[Dict]:
	result = []
	for i in instances:
		if i["State"]["Name"] == "running":
			result.append(i)
	return result

def next_instance_number(instances: List[Dict]) -> int:
	nums = []
	for inst in instances:
		n = extract_instance_number(inst)
		if n != 10**9:
			nums.append(n)
	return 1 if not nums else max(nums) + 1

def start_instances(instances: List[Dict], count: int) -> None:
	if count <= 0:
		return
	ids = [i["InstanceId"] for i in sorted(instances, key=extract_instance_number)[:count]]
	if ids:
		print(f"starting stopped instances: {ids}", flush=True)
		ec2.start_instances(InstanceIds=ids)

def launch_instances(count: int, starting_number: int) -> None:
	for i in range(count):
		instance_number = starting_number + i
		name = f"app-tier-instance-{instance_number}"
		print(f"Launching new instance: {name}", flush=True)

		ec2.run_instances(
			ImageId=AMI_ID,
			InstanceType=INSTANCE_TYPE,
			MinCount=1,
			MaxCount=1,
			KeyName=KEY_NAME,
			SecurityGroupIds=[APP_SECURITY_GROUP_ID],
			SubnetId=SUBNET_ID,
			TagSpecifications=[
				{
					"ResourceType": "instance",
					"Tags": [
						{"Key": "Name", "Value": name},
					],
				}
			],
		)

def stop_instances(instances: List[Dict], count: int) -> None:
	if count <= 0:
		return

	candidates = sorted(instances, key=extract_instance_number, reverse=True)[:count]
	ids = [i["InstanceId"] for i in candidates if i["State"]["Name"] == "running"]

	if ids:
		print(f"Stopping running instances: {ids}", flush=True)
		ec2.stop_instances(InstanceIds=ids)

ZERO_LOAD_POLLS = 4
zero_load_streak = 0

def reconcile() -> None:
	global zero_load_streak
	attrs = sqs.get_queue_attributes(
		QueueUrl = REQ_QUEUE_URL,
		AttributeNames=[
			"ApproximateNumberOfMessages",
			"ApproximateNumberOfMessagesNotVisible",
		],
	)["Attributes"]

	visible = int(attrs.get("ApproximateNumberOfMessages", "0"))
	inflight = int(attrs.get("ApproximateNumberOfMessagesNotVisible", "0"))
	load = visible + inflight


	instances = list_app_instances()
	active = running_or_pending(instances)
	stopped = stopped_instances(instances)
	running = [i for i in instances if i["State"]["Name"] == "running"]

	current_active = len(active)
	running_count = len(running)
	pending_count = current_active - running_count

	if load == 0 and pending_count==0 and running_count==0:
		zero_load_streak += 1
	elif load == 0 and running_count > 0:
		zero_load_streak += 1
	else:
		zero_load_streak = 0

	if load > 0:
		desired=MAX_APP_INSTANCES
	elif pending_count > 0:
		desired = current_active
	elif zero_load_streak >= ZERO_LOAD_POLLS:
		desired = 0
	else:
		desired = current_active

	print(f"visible={visible}, inflight={inflight}, load={load}, zero_streak={zero_load_streak}, desired={desired}, current_active={current_active}, running={running_count}, pending = {pending_count}, stopped={len(stopped)}", flush=True)

	if desired > current_active:
		need = desired - current_active
		to_start = min(need, len(stopped))
		start_instances(stopped, to_start)
	
	elif desired < current_active:
		excess = running_count - desired
		stop_instances(running, excess)

def main() -> None:
	print("controller.py started", flush=True)
	while True:
		try:
			reconcile()
		except Exception as e:
			print(f"Controller error: {e}", flush=True)
		time.sleep(POLL_INTERVAL)

if __name__ == "__main__":
	main()	
