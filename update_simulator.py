import xmlrpc.client
import random
import time
import threading

URL = "http://localhost:8069"
DB = "odoo-db"          
USER = "aa"       
PASS = "123"       

print("Connecting to Odoo ORM...")
common = xmlrpc.client.ServerProxy(f"{URL}/xmlrpc/2/common")
uid = common.authenticate(DB, USER, PASS, {})

if not uid:
    raise Exception("Authentication Failed! Check your credentials.")

models = xmlrpc.client.ServerProxy(f"{URL}/xmlrpc/2/object")
print(f"Authenticated successfully! UID: {uid}")
customer_cache = []
template_cache = []

def get_or_create_customer(models, db, uid, password, cache, new_customer_chance=0.005):
    """
    Simulates customer acquisition with a local memory cache to prevent network throttling.
    """
    roll = random.random()
    
    if roll >= new_customer_chance:
        if not cache:
            fetched_ids = models.execute_kw(db, uid, password, 'res.partner', 'search', [
                [('active', '=', True)]
            ])
            cache.extend(fetched_ids)
        
        if cache:
            selected_id = random.choice(cache)
            return selected_id

    new_customer_id = models.execute_kw(db, uid, password, 'res.partner', 'create', [{
        'name': f'Synthetic Customer {random.randint(10000, 99999)}',
        'city': random.choice(['Hanoi', 'New York', 'London', 'Tokyo']),
        'email': f'sim_{random.randint(10000, 99999)}@synthetic.com'
    }])
    
    cache.append(new_customer_id)
    return new_customer_id
def get_or_create_product_template(models, db, uid, password, cache, new_template_chance=0.005):
    """
    Simulates product catalog expansion with a local memory cache.
    Returns the product.template ID (Useful for modifying dimensions like price/name later).
    
    :param new_template_chance: Float (e.g., 0.02 = 2% chance to launch a new product)
    """
    roll = random.random()
    
    if roll >= new_template_chance:
        if not cache:
            fetched_ids = models.execute_kw(db, uid, password, 'product.template', 'search', [
                [('active', '=', True)]
            ])
            cache.extend(fetched_ids)
        
        if cache:
            selected_id = random.choice(cache)
            return selected_id

    new_template_id = models.execute_kw(db, uid, password, 'product.template', 'create', [{
        'name': f'Synthetic Item v{random.randint(100, 999)}',
        'list_price': round(random.uniform(15.0, 850.0), 2),
        'type': 'consu',
        'default_code': f'SKU-{random.randint(1000, 9999)}' 
    }])
    
    cache.append(new_template_id)
    return new_template_id
def get_random_product_variant(models, db, uid, password, template_id):
    """
    Takes a Product Template ID and asks Odoo for a valid Product Variant ID.
    Optimized for synthetic environments (ignores active/archived checks).
    """
    variant_ids = models.execute_kw(db, uid, password, 'product.product', 'search', [
        [('product_tmpl_id', '=', template_id)]
    ])
    
    if not variant_ids:
        raise Exception(f"[!] Critical Error: Template {template_id} has no variants attached.")
    
    selected_variant_id = random.choice(variant_ids)
    
    return selected_variant_id
def create_synthetic_sales_order(models, db, uid, password, customer_cache, template_cache):
    """
    Orchestrates a complete, multi-line Sales Order transaction.
    Returns the created sale.order ID.
    """
    try:
        partner_id = get_or_create_customer(models, db, uid, password, customer_cache)
        order_id = models.execute_kw(db, uid, password, 'sale.order', 'create', [{
            'partner_id': partner_id
        }])
        num_lines = random.randint(1, 4)
        for i in range(num_lines):
            template_id = get_or_create_product_template(models, db, uid, password, template_cache)
            variant_id = get_random_product_variant(models, db, uid, password, template_id)
            qty = random.randint(1, 10)
            line_id = models.execute_kw(db, uid, password, 'sale.order.line', 'create', [{
                'order_id': order_id,
                'product_id': variant_id,
                'product_uom_qty': qty
            }])
        return order_id

    except Exception as e:
        print(f"[!] Critical ORM Error during transaction pipeline: {e}")
        return None
def mutate_random_customer(models, db, uid, password, cache):
    """
    Simulates a customer moving or updating their profile.
    Picks a random customer from the local cache and updates their city.
    """

    if not cache:
        return None
        
    customer_id = random.choice(cache)
    new_city = random.choice(['Hanoi', 'New York', 'London', 'Tokyo', 'Paris', 'Berlin', 'Sydney', 'Seoul'])
    
    models.execute_kw(db, uid, password, 'res.partner', 'write', [[customer_id], {
        'city': new_city
    }])
    
    return customer_id
def mutate_random_product_template(models, db, uid, password, cache):
    """
    Simulates dynamic pricing, inflation, or catalog corrections.
    Picks a random product template from the local cache and changes its price.
    """
    if not cache:
        return None
        
    template_id = random.choice(cache)
    
    new_price = round(random.uniform(10.0, 999.0), 2)
    
    models.execute_kw(db, uid, password, 'product.template', 'write', [[template_id], {
        'list_price': new_price
    }])
    return template_id

def sales_worker():
    """Runs at absolute maximum speed. No brakes."""
    print("[Thread: Sales] Booted. Running at FULL SPEED...")
    
    local_models = xmlrpc.client.ServerProxy(f"{URL}/xmlrpc/2/object")
    
    transaction_count = 0
    while True:
        transaction_count += 1
        if transaction_count % 50 == 0:
            print(f"[Thread: Sales] Processed {transaction_count} transactions so far...")
            
        create_synthetic_sales_order(local_models, DB, uid, PASS, customer_cache, template_cache)

def customer_mutator_worker():
    """Runs slowly. Mutates a customer every 60 seconds."""
    print("[Thread: Customers] Booted. Mutating every 60s...")
    
    local_models = xmlrpc.client.ServerProxy(f"{URL}/xmlrpc/2/object")
    
    while True:
        time.sleep(60)
        mutate_random_customer(local_models, DB, uid, PASS, customer_cache)

def product_mutator_worker():
    """Runs very slowly. Mutates a product price every 120 seconds."""
    print("[Thread: Products] Booted. Mutating every 120s...")
    
    local_models = xmlrpc.client.ServerProxy(f"{URL}/xmlrpc/2/object")
    
    while True:
        time.sleep(120)
        mutate_random_product_template(local_models, DB, uid, PASS, template_cache)
print("Igniting Multithreaded Chaos Engine (Press Ctrl+C to stop)...")

t_sales = threading.Thread(target=sales_worker, daemon=True)
t_customers = threading.Thread(target=customer_mutator_worker, daemon=True)
t_products = threading.Thread(target=product_mutator_worker, daemon=True)

t_sales.start()
t_customers.start()
t_products.start()

try:
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    print("\n[!] Chaos Simulation halted by user. Shutting down threads...")
