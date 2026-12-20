import csv
import uret_csv



with open('products.csv', 'w', newline='') as f:
    writer = csv.writer(f)

    writer.writerow(['product_id'])
    for a in  uret_csv.products:
        writer.writerow([a])

