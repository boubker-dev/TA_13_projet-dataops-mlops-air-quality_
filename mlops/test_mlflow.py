import mlflow

mlflow.set_tracking_uri("http://localhost:5000")
mlflow.set_experiment("test-kan24")

with mlflow.start_run():
    mlflow.log_param("modele", "test")
    mlflow.log_metric("precision", 0.95)
    with open("note.txt", "w") as f:
        f.write("premier artefact")
    mlflow.log_artifact("note.txt")

print("Run enregistre !")
