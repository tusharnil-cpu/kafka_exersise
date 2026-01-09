from auth import get_admin
from confluent_kafka.admin import NewTopic
from confluent_kafka.admin import NewPartitions

# this is of type AAdminClient which is a class defined by confluent 
admin = get_admin()

def F(topic,partitions):

    # these are some field missing cases 
    if not topic: 
        print('missing field topic')
        exit(-1)

    if partitions < 0:
        print('inavlid value entred for number of partitions')
        exit(-1)

    # print(topic,partitions)
    
    topicData = admin.list_topics()
    if topic in topicData.topics:
        curr = len(topicData.topics[topic].partitions)
        if curr < partitions:

            try:
                admin.create_partitions([NewPartitions(topic, partitions)])
                print(f"topic: {topic} partitions_before: {curr} current_no_partitions: {partitions}")
            except Exception as e:
                print("failed ", e)
        
        else:
            print(f"topic: {topic} partitions_before: {curr} current_no_partitions: {partitions}")
    else:
        # Create a new topic
        new_topic = NewTopic(
            topic= topic,
            num_partitions= partitions,
            replication_factor= 1
        )
        chn = admin.create_topics([new_topic])
        for key, val in chn.items():
            try:
                val.result()
                print("Created topic: " + key)
            except Exception as e:
                print("Failed to create " + key + " throwing " , e)
