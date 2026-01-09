import csv
from kafka import F

file = open('ex.csv',mode='r',newline='',encoding='utf-8')
# to not read the first line of csv
skip_title = 1

# applies F on each entry  
for a in file:

    if skip_title == 1:
        skip_title = 0
        continue

    curr = a.split(',')

    topic = curr[0]
    partations = int(curr[1])

    F(topic,partations)