
# import sys
# import csv

# reader = csv.reader(sys.stdin)
# for row in reader:
#     if len(row) < 9:  
#         continue
#     if row[0] in ("pickup_datetime", "lpep_pickup_datetime"):
#         continue
#     try:
#         date = row[1].split(' ')[0]
#         distance = float(row[8])
#         print("{}\t{}\t{}".format(date, distance, 1))
#     except:
#         continue
#!/usr/bin/env python3
#!/usr/bin/env python3
import sys
import csv
from datetime import datetime

bin_size = 5  


for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    reader = csv.reader([line])
    for row in reader:
        try:
            
            pickup = row[1]  
            dropoff = row[2] 

            
            pickup_dt = datetime.strptime(pickup, "%Y-%m-%d %H:%M:%S")
            dropoff_dt = datetime.strptime(dropoff, "%Y-%m-%d %H:%M:%S")

            
            duration = (dropoff_dt - pickup_dt).total_seconds() / 60.0
            if duration <= 0:
                continue

            
            start_bin = int(duration // bin_size) * bin_size
            end_bin = start_bin + bin_size
            bin_key = str(start_bin) + "-" + str(end_bin) + " min"

            
            print(bin_key + "\t1")
        except:
            continue
