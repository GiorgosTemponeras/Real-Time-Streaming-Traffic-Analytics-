from flask import Flask, jsonify
from pymongo import MongoClient

app = Flask(__name__)

try:
    client = MongoClient("mongodb://localhost:27017/")
    db = client["traffic"]
    print("REST API: Συνδέθηκε επιτυχώς με τη MongoDB.")
except Exception as e:
    print(f"REST API: Αποτυχία σύνδεσης: {e}")

@app.route("/api/stats", methods=["GET"])
def get_all_stats():
    # Επιστρέφει όλα τα στατιστικά χωρίς το εσωτερικό αναγνωριστικό _id της Mongo
    records = list(db["stats"].find({}, {"_id": 0}))
    return jsonify(records)

@app.route("/api/stats/link/<string:link_name>", methods=["GET"])
def get_stats_by_link(link_name):
    # Φιλτράρισμα βάσει του ονόματος του link
    records = list(db["stats"].find({"link": link_name}, {"_id": 0}))
    if not records:
        return jsonify({"message": f"Δεν βρέθηκαν στατιστικά για το link {link_name}"}), 404
    return jsonify(records)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)