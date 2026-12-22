from uxsim import *
import random
from PIL import Image
import numpy as np
import time
import json
from kafka import KafkaProducer

# Βοηθητική συνάρτηση μετατροπής τύπων (όπως δόθηκε)
def convert(obj):
    if isinstance(obj, (np.integer,)): return int(obj)
    if isinstance(obj, (np.floating,)): return float(obj)
    if isinstance(obj, (np.ndarray,)): return obj.tolist()
    return obj

# Η συνάρτηση του καθηγητή για το στήσιμο του δικτύου
def simulate_traffic():
    seed = None
    W = World(
        name="",
        deltan=5,
        tmax=3600,  # 1 hour simulation
        print_mode=1, save_mode=0, show_mode=1,
        random_seed=seed,
        duo_update_time=600
    )
    random.seed(seed)

    signal_time = 20  
    sf_1 = 1            
    sf_2 = 2

    # Κόμβοι δικτύου
    I1 = W.addNode("I1", 1, 0, signal=[signal_time * sf_1, signal_time * sf_2])
    I2 = W.addNode("I2", 2, 0, signal=[signal_time * sf_1, signal_time * sf_2])
    I3 = W.addNode("I3", 3, 0, signal=[signal_time * sf_1, signal_time * sf_2])
    I4 = W.addNode("I4", 4, 0, signal=[signal_time * sf_1, signal_time * sf_2])
    W1 = W.addNode("W1", 0, 0)
    E1 = W.addNode("E1", 5, 0)
    N1 = W.addNode("N1", 1, 1)
    N2 = W.addNode("N2", 2, 1)
    N3 = W.addNode("N3", 3, 1)
    N4 = W.addNode("N4", 4, 1)
    S1 = W.addNode("S1", 1, -1)
    S2 = W.addNode("S2", 2, -1)
    S3 = W.addNode("S3", 3, -1)
    S4 = W.addNode("S4", 4, -1)

    # Σύνδεσμοι (Links)
    for n1, n2 in [[W1, I1], [I1, I2], [I2, I3], [I3, I4], [I4, E1]]:
        W.addLink(n2.name + n1.name, n2, n1, length=500, free_flow_speed=50, jam_density=0.2, number_of_lanes=3, signal_group=0)

    for n1, n2 in [[N1, I1], [I1, S1], [N3, I3], [I3, S3]]:
        W.addLink(n1.name + n2.name, n1, n2, length=500, free_flow_speed=30, jam_density=0.2, signal_group=1)

    for n1, n2 in [[N2, I2], [I2, S2], [N4, I4], [I4, S4]]:
        W.addLink(n2.name + n1.name, n2, n1, length=500, free_flow_speed=30, jam_density=0.2, signal_group=1)

    # Ζήτηση (Demand)
    dt = 30
    demand = 2
    for t in range(0, 3600, dt):
        dem = random.uniform(0, demand)
        for n1, n2 in [[N1, S1], [S2, N2], [N3, S3], [S4, N4]]:
            W.adddemand(n1, n2, t, t + dt, dem * 0.25)
        for n1, n2 in [[E1, W1], [N1, W1], [S2, W1], [N3, W1], [S4, W1]]:
            W.adddemand(n1, n2, t, t + dt, dem * 0.75)
            
    return W

# def run_simulation(W):
#     W.exec_simulation() # this is blocking — it runs the entire simulation until the end.

#     W.analyzer.print_simple_stats()
#     W.analyzer.basic_to_pandas()
#     W.analyzer.vehicles_to_pandas().head(20)

#     ## UXSIM generates one PNG file per animation frame (out/network_anim_0000.png, out/network_anim_0001.png, ...) or anim_network0.gif, etc
#     W.analyzer.network_anim(detailed=0, network_font_size=1, figsize=(6,6))
#     img = Image.open("out/anim_network0.gif")
#     img.show()

# Το προτεινόμενο loop με το timeline replay, προσαρμοσμένο στις απαιτήσεις
def kafka_producer_loop(W, topic="vehicle_positions", delay_n=1.0):
    try:
        producer = KafkaProducer(
            bootstrap_servers="localhost:19092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        print("KafkaProducer OK")
    except Exception as e:
        print(f"Σφάλμα σύνδεσης στον Redpanda: {e}")
        return

    # Εκτέλεση ολόκληρης της εξομοίωσης πρώτα (όπως το template)
    print("Εκτέλεση εξομοίωσης UXSIM...")
    W.exec_simulation()
    
    df = W.analyzer.vehicles_to_pandas()
    time_col = 't'
    times = sorted(df[time_col].unique())

    print("Έναρξη ροής δεδομένων (Replay Timeline)...")
    for t in times:
        snapshot = df[df[time_col] == t]
        
        for _, row in snapshot.iterrows():
            dict_row = {k: convert(v) for k, v in row.to_dict().items()}
            
            # Κρίσιμο Φιλτράρισμα: Αποστολή μόνο αν το όχημα κινείται (ταχύτητα > 0)
            if dict_row.get('v', 0) > 0:
                producer.send(topic, dict_row)
                
        producer.flush()
        print(f"Timestep {t}: ---------- flushed ----------")
        time.sleep(delay_n) # Καθυστέρηση αναπαραγωγής

if __name__ == "__main__":

    N = 1.0
    if len(sys.argv) > 1:
        N = float(sys.argv[1])
    world = simulate_traffic()
    kafka_producer_loop(world, delay_n=N)