# import sys

# current_date = None
# current_distance = 0.0
# current_count = 0

# for line in sys.stdin:
#     line = line.strip()
#     if not line:
#         continue
#     parts = line.split('\t')
#     if len(parts) != 3:
#         continue
#     date, distance, count = parts
#     try:
#         distance = float(distance)
#         count = int(count)
#     except ValueError:
#         continue

#     if current_date == date:
#         current_distance += distance
#         current_count += count
#     else:
#         if current_date:
#             print("{}\t{}\t{}".format(current_date, current_distance, current_count))
#         current_date = date
#         current_distance = distance
#         current_count = count

# if current_date:
#     print("{}\t{}\t{}".format(current_date, current_distance, current_count))

#!/usr/bin/env python3
import sys

current_bin = None
current_count = 0


for line in sys.stdin:
    line = line.strip()
    if not line:
        continue

    bin_key, count = line.split("\t", 1)
    try:
        count = int(count)
    except ValueError:
        continue

    if current_bin == bin_key:
        current_count += count
    else:
        if current_bin:
            
            print(current_bin + "\t" + str(current_count))
        current_bin = bin_key
        current_count = count


if current_bin:
    print(current_bin + "\t" + str(current_count))
