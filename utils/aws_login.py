
import json
import subprocess
import urllib.request
import urllib.parse

PROFILE = "console-login"

policy = {
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": "*",
            "Resource": "*"
        }
    ]
}

# Get federation credentials
result = subprocess.check_output([
    "aws", "sts", "get-federation-token",
    "--name", "phi-admin-console",
    "--profile", PROFILE,
    "--duration-seconds", "3600",
    "--policy", json.dumps(policy),
    "--output", "json",
    "--no-cli-pager"
])

creds = json.loads(result)["Credentials"]

session = {
    "sessionId": creds["AccessKeyId"],
    "sessionKey": creds["SecretAccessKey"],
    "sessionToken": creds["SessionToken"]
}

endpoint = "https://signin.aws.amazon.com/federation"

# Request sign-in token
data = urllib.parse.urlencode({
    "Action": "getSigninToken",
    "Session": json.dumps(session)
}).encode()

with urllib.request.urlopen(
    endpoint, data=data, timeout=30
) as response:
    token = json.load(response)["SigninToken"]

# Generate console login URL
login_url = endpoint + "?" + urllib.parse.urlencode({
    "Action": "login",
    "Issuer": "",
    "Destination": "https://console.aws.amazon.com/",
    "SigninToken": token
})

print("\nAWS Console Login URL:\n")
print(login_url)
print("\nURL expires in 15 minutes.")
