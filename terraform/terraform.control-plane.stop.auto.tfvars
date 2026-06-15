project_id = "atg-event-streaming-platform"
region = "asia-south1"
location = "asia-south1"
vpc_name = "pipeline-vpc"
subnet_name = "pipeline-subnet"
subnet_cidr = "10.10.0.0/24"
terraform_deployer_member = "serviceAccount:terraform-deployer@atg-event-streaming-platform.iam.gserviceaccount.com"
create_shared_network_resources = false

aws_sqs_queue_url = "https://sqs.<region>.amazonaws.com/<account>/<queue>"
aws_region = "ap-south-1"

aws_access_key_token = ""
aws_secret_key_token = ""
aws_token_signing_key = ""

deploy_control_plane = true
deploy_pipeline = false
orchestrator_enabled = false
frontend_enabled = false
orchestrator_image = "asia-south1-docker.pkg.dev/atg-event-streaming-platform/streaming/streaming-backend:h-74f25b090eaa"
frontend_image = "asia-south1-docker.pkg.dev/atg-event-streaming-platform/streaming/streaming-frontend:h-40258c454b00"
orchestrator_use_vpc_connector = true
