import yaml
from confluent_kafka.admin import AdminClient

auth = open('config.yaml','r')
config = yaml.safe_load(auth)
auth.close()

def get_admin():
    return AdminClient({
        'bootstrap.servers': config['bootstrap_servers'],
        'security.protocol': config['security_protocol']
    })