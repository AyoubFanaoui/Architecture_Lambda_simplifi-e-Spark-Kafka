"""
Serving Layer - Fusion des résultats Batch et Streaming
Ce script fusionne les vues batch (précises mais anciennes) et
streaming (rapides mais récentes) pour fournir une vue finale unifiée.
"""

import json
import os
from glob import glob

def load_batch_view(batch_output_dir="app/batch_output"):
    """
    Charge la vue batch depuis les fichiers JSON générés.
    Retourne un dictionnaire {customer: total_amount}
    """
    batch_view = {}
    
    # Recherche de tous les fichiers JSON dans le répertoire batch_output
    json_files = glob(os.path.join(batch_output_dir, "*.json"))
    
    if not json_files:
        print(f"⚠ Aucun fichier trouvé dans {batch_output_dir}")
        return batch_view
    
    # Lecture de tous les fichiers JSON
    for json_file in json_files:
        try:
            with open(json_file, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if line:
                        record = json.loads(line)
                        customer = record.get("customer")
                        total_amount = record.get("total_amount", 0)
                        if customer:
                            batch_view[customer] = total_amount
        except Exception as e:
            print(f"Erreur lors de la lecture de {json_file}: {e}")
    
    return batch_view

def load_streaming_view(streaming_data=None):
    """
    Charge la vue streaming. Dans un vrai système, cela viendrait
    d'une base de données NoSQL ou d'un cache. Ici, on simule avec
    un dictionnaire Python.
    """
    if streaming_data is None:
        # Simulation : données streaming récentes
        # Dans un vrai système, cela viendrait de la Speed Layer
        streaming_data = {
            "Ali": 50,      # Nouvelles transactions récentes
            "Sara": 30,
            "Mohamed": 100
        }
    
    return streaming_data

def merge_views(batch_view, streaming_view):
    """
    Fusionne les vues batch et streaming.
    Pour chaque client, additionne le total batch et le total streaming.
    """
    final_view = {}
    
    # Récupération de tous les clients uniques
    all_customers = set(batch_view.keys()) | set(streaming_view.keys())
    
    for customer in all_customers:
        batch_total = batch_view.get(customer, 0)
        streaming_total = streaming_view.get(customer, 0)
        final_view[customer] = batch_total + streaming_total
    
    return final_view

def main():
    print("=" * 60)
    print("SERVING LAYER - Fusion des vues Batch et Streaming")
    print("=" * 60)
    
    # Chargement de la vue batch
    print("\n1. Chargement de la Batch View...")
    batch_view = load_batch_view()
    print(f"   ✓ Batch View chargée: {len(batch_view)} clients")
    print(f"   Contenu: {batch_view}")
    
    # Chargement de la vue streaming
    print("\n2. Chargement de la Streaming View...")
    streaming_view = load_streaming_view()
    print(f"   ✓ Streaming View chargée: {len(streaming_view)} clients")
    print(f"   Contenu: {streaming_view}")
    
    # Fusion des deux vues
    print("\n3. Fusion des vues...")
    final_view = merge_views(batch_view, streaming_view)
    
    # Affichage de la vue finale
    print("\n" + "=" * 60)
    print("VUE FINALE SERVING (Batch + Streaming)")
    print("=" * 60)
    print(json.dumps(final_view, indent=2, ensure_ascii=False))
    print("=" * 60)
    
    # Écriture dans un fichier (optionnel, pour validation)
    output_file = "app/serving_view.json"
    with open(output_file, 'w', encoding='utf-8') as f:
        json.dump(final_view, f, indent=2, ensure_ascii=False)
    
    print(f"\n✓ Vue finale sauvegardée dans {output_file}")

if __name__ == "__main__":
    main()

