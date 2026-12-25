import random
import csv
from datetime import date

products = [1,2,3,4,5,6]
dates = [date(2026,12,17), date(2026,12,18)]

if __name__ == '__main__':
    sales = []

    for order_id in range(1,21):
        product_id = random.choice(products)
        quantity = random.choice(range(1,6))
        order_date = random.choice(dates)
        dict_s = {'product_id': product_id, 'order_id': order_id, 'quantity': quantity, 'order_date': order_date}
        sales.append(dict_s)

    # test rows: order_id > 20 so they never collide with the loop

    # error: order_id is missing (null check)
    missing_order_id = {'product_id':1, 'order_id':None, 'quantity':3, 'order_date':dates[0]}
    # conflicting duplicate: same order_id + product_id, different quantity -> both rejected
    conflicting_dup_a = {'product_id':2, 'order_id':21, 'quantity':5, 'order_date':dates[0]}
    conflicting_dup_b = {'product_id':2, 'order_id':21, 'quantity':6, 'order_date':dates[0]}
    # error: negative quantity
    negative_quantity = {'product_id':1, 'order_id':23, 'quantity':-1, 'order_date':dates[0]}
    # error: quantity 0, a sale can't have 0 items (this is sales data, not stock)
    zero_quantity = {'product_id':3, 'order_id':29, 'quantity':0, 'order_date':dates[1]}
    # error: product_id not in catalog (catalog is 1-6)
    unknown_product = {'product_id':30, 'order_id':28, 'quantity':3, 'order_date':dates[1]}
    # valid: same order, two different products -> both accepted (false positive test)
    same_order_item_a = {'product_id':2, 'order_id':39, 'quantity':2, 'order_date':dates[1]}
    same_order_item_b = {'product_id':3, 'order_id':39, 'quantity':5, 'order_date':dates[1]}
    # exact duplicate: all values identical -> keep one, drop the other
    exact_dup_a = {'product_id':5, 'order_id':37, 'quantity':5, 'order_date':dates[1]}
    exact_dup_b = {'product_id':5, 'order_id':37, 'quantity':5, 'order_date':dates[1]}
    # exact duplicate x3: one valid sale, two copies -> keep one, reject two
    triple_dup_a = {'product_id':5, 'order_id':40, 'quantity':2, 'order_date':dates[1]}
    triple_dup_b = {'product_id':5, 'order_id':40, 'quantity':2, 'order_date':dates[1]}
    triple_dup_c = {'product_id':5, 'order_id':40, 'quantity':2, 'order_date':dates[1]}
    # one row breaks two rules (not in catalog + negative quantity) -> must be counted once
    two_errors = {'product_id':12, 'order_id':30, 'quantity':-1, 'order_date':dates[1]}
    # error: product_id is missing -> must be counted once
    missing_product_id = {'product_id':None, 'order_id':41, 'quantity':3, 'order_date':dates[1]}
    # two identical rows, both with a bad quantity -> both rejected, each counted once
    bad_dup_a = {'product_id':3, 'order_id':60, 'quantity':-1, 'order_date':dates[1]}
    bad_dup_b = {'product_id':3, 'order_id':60, 'quantity':-1, 'order_date':dates[1]}

    adding_all = [missing_order_id, conflicting_dup_a, conflicting_dup_b,
                  negative_quantity, zero_quantity, unknown_product,
                  same_order_item_a, same_order_item_b, exact_dup_a, exact_dup_b,
                  triple_dup_a, triple_dup_b, triple_dup_c,
                  two_errors, missing_product_id, bad_dup_a, bad_dup_b]

    sales.extend(adding_all)

    with open('sales.csv','w',newline='') as csvfile:
        field_names = ['product_id','order_id','quantity','order_date']
        writer = csv.DictWriter(csvfile,fieldnames=field_names)
        writer.writeheader()
        writer.writerows(sales)