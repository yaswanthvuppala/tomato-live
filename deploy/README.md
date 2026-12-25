# Tomato Live — Option A AWS Deployment Guide (EC2 `t4g.small` + Docker Compose + Caddy)

This deploys Tomato Live on a single **Amazon Linux 2023 Arm64 (Graviton) `t4g.small`** instance in **`ap-south-1`** (Mumbai) with:
- Automatic HTTPS via **Caddy** (`flush_interval -1` for live SSE)
- Private Docker-only **PostgreSQL 16** (on encrypted EBS) and **Redis 7** (`noeviction`)
- One-shot automatic schema migration before API startup
- **No SSH port 22** (managed via **AWS Systems Manager Session Manager**)
- **IMDSv2 required** with `HttpPutResponseHopLimit=2` for containers
- **`CpuCredits=standard`** to prevent silent T4g unlimited surplus charges

---

## 1. Set a Monthly Budget Alert First (in `us-east-1`)

> The AWS Budgets API must be called with `--region us-east-1`.

```powershell
$ACCOUNT_ID = aws sts get-caller-identity --query Account --output text
aws budgets create-budget --region us-east-1 --account-id $ACCOUNT_ID `
  --budget '{"BudgetName":"TomatoLive-Jan","BudgetLimit":{"Amount":"25","Unit":"USD"},"TimeUnit":"MONTHLY","BudgetType":"COST"}' `
  --notifications-with-subscribers '[{"Notification":{"NotificationType":"ACTUAL","ComparisonOperator":"GREATER_THAN","Threshold":80,"ThresholdType":"PERCENTAGE"},"Subscribers":[{"SubscriptionType":"EMAIL","Address":"YOUR_EMAIL@example.com"}]}]'
```

---

## 2. Create IAM Role + Instance Profile (SSM Session Manager — No SSH Keys)

```powershell
$REGION = "ap-south-1"

$trust = '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}'
aws iam create-role --role-name tomato-live-ec2-role --assume-role-policy-document $trust
aws iam attach-role-policy --role-name tomato-live-ec2-role --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
aws iam create-instance-profile --instance-profile-name tomato-live-ec2-profile
aws iam add-role-to-instance-profile --instance-profile-name tomato-live-ec2-profile --role-name tomato-live-ec2-role
```

---

## 3. Create Security Group (Only 80 & 443 Open)

```powershell
$VPC_ID = aws ec2 describe-vpcs --region $REGION --filters "Name=isDefault,Values=true" --query "Vpcs[0].VpcId" --output text
$SG_ID = aws ec2 create-security-group --region $REGION `
  --group-name tomato-live-sg `
  --description "Tomato Live HTTP/HTTPS only (managed via SSM)" `
  --vpc-id $VPC_ID --query GroupId --output text

aws ec2 authorize-security-group-ingress --region $REGION --group-id $SG_ID --protocol tcp --port 80 --cidr 0.0.0.0/0
aws ec2 authorize-security-group-ingress --region $REGION --group-id $SG_ID --protocol tcp --port 443 --cidr 0.0.0.0/0
```

*(Ports `22`, `5432`, `6379`, and `8080` stay closed to the internet.)*

---

## 4. Launch `t4g.small` (AL2023 Arm64) + Allocate Elastic IP

```powershell
$AMI_ID = aws ssm get-parameter --region $REGION `
  --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64 `
  --query Parameter.Value --output text

$INSTANCE_ID = aws ec2 run-instances --region $REGION `
  --image-id $AMI_ID `
  --instance-type t4g.small `
  --credit-specification CpuCredits=standard `
  --iam-instance-profile Name=tomato-live-ec2-profile `
  --security-group-ids $SG_ID `
  --metadata-options "HttpTokens=required,HttpPutResponseHopLimit=2,HttpEndpoint=enabled" `
  --block-device-mappings '[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":20,"VolumeType":"gp3","Encrypted":true,"DeleteOnTermination":true}}]' `
  --user-data file://deploy/ec2-user-data.sh `
  --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=tomato-live-jan}]' `
  --query "Instances[0].InstanceId" --output text

aws ec2 wait instance-running --region $REGION --instance-ids $INSTANCE_ID

$EIP_ALLOC = aws ec2 allocate-address --region $REGION --domain vpc --query AllocationId --output text
$PUBLIC_IP = aws ec2 describe-addresses --region $REGION --allocation-ids $EIP_ALLOC --query "Addresses[0].PublicIp" --output text
aws ec2 associate-address --region $REGION --instance-id $INSTANCE_ID --allocation-id $EIP_ALLOC

Write-Host "INSTANCE_ID=$INSTANCE_ID | PUBLIC_IP=$PUBLIC_IP | NIP_IO=$PUBLIC_IP.nip.io"
```

---

## 5. Deploy Tomato Live via SSM Session Manager

```powershell
aws ssm start-session --region $REGION --target $INSTANCE_ID
```

Inside the EC2 session:

```bash
cd /opt/tomato-live
git clone <YOUR_REPO_URL> .
cp .env.prod.example .env.prod
nano .env.prod
# Set:
#   DOMAIN=<PUBLIC_IP>.nip.io    (or your own domain pointing A record -> PUBLIC_IP)
#   POSTGRES_PASSWORD=$(openssl rand -hex 24)  (put same password in DATABASE_URL)
#   JWT_SECRET=$(openssl rand -hex 32)
#   WEBHOOK_SECRET=whsec_aiopen_r2_test        (or random if evaluator does not require it)
#   ENABLE_EVAL_HOOKS=false                    (set true ONLY if evaluator calls /api/eval/actors)

docker compose -f docker-compose.prod.yml --env-file .env.prod up -d --build
docker compose -f docker-compose.prod.yml --env-file .env.prod ps
docker compose -f docker-compose.prod.yml --env-file .env.prod exec api /app/migrate -dir /app/migrations verify
```

---

## 6. Smoke Verify Live HTTPS Endpoints

```bash
DOMAIN="<PUBLIC_IP>.nip.io"
curl -fsS "https://${DOMAIN}/health"
curl -fsSI "https://${DOMAIN}/docs"
curl -fsS "https://${DOMAIN}/docs/openapi.yaml" | head -n 10
```

Enable daily Postgres backup cron:
```bash
chmod +x /opt/tomato-live/deploy/backup-postgres.sh
(crontab -l 2>/dev/null; echo "0 3 * * * /opt/tomato-live/deploy/backup-postgres.sh >> /var/log/tomato-backup.log 2>&1") | crontab -
```

---

## 7. Updating Code Later

```bash
cd /opt/tomato-live
git pull
docker compose -f docker-compose.prod.yml --env-file .env.prod up -d --build
```

---

## 8. February 1 Cleanup Checklist (Return to `$0`)

```powershell
# 1. Terminate EC2 instance (root encrypted EBS deletes automatically)
aws ec2 terminate-instances --region ap-south-1 --instance-ids $INSTANCE_ID
aws ec2 wait instance-terminated --region ap-south-1 --instance-ids $INSTANCE_ID

# 2. Release Elastic IP (unassociated EIPs cost money!)
aws ec2 release-address --region ap-south-1 --allocation-id $EIP_ALLOC

# 3. Remove security group and IAM profile/role
aws ec2 delete-security-group --region ap-south-1 --group-id $SG_ID
aws iam remove-role-from-instance-profile --instance-profile-name tomato-live-ec2-profile --role-name tomato-live-ec2-role
aws iam delete-instance-profile --instance-profile-name tomato-live-ec2-profile
aws iam detach-role-policy --role-name tomato-live-ec2-role --policy-arn arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore
aws iam delete-role --role-name tomato-live-ec2-role
```

*(Also double-check EC2 Volumes and Snapshots in the console to confirm nothing is orphaned.)*

