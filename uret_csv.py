import random
import csv

products = [1,2,3,4,5,6]
sales = []

for order_id in range(1,21):
    product_id = (random.choice(products))
    quantity = random.choice(range(1,6))
    dict_s = {'product_id': product_id, 'order_id': order_id, 'quantity': quantity}
    sales.append(dict_s)



product_without_orderid =  {'product_id': 1, 'order_id': None,'quantity': 3}
duplicated_product = {'product_id':2, 'order_id':21,'quantity':5} 
duplicated_product2 = {'product_id':2 , 'order_id':21,'quantity':6}
product_quantity_error =  {'product_id':1 ,'order_id':23, 'quantity':-1}


sales.append(product_without_orderid)
sales.append(duplicated_product)
sales.append(duplicated_product2)
sales.append(product_quantity_error)
with open('sales.csv','w',newline='') as csvfile:
  

     field_names = ['product_id','order_id','quantity']
     writer = csv.DictWriter(csvfile,fieldnames=field_names)
     writer.writeheader()
     writer.writerows(sales)










