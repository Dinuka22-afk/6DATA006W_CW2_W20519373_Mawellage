import os
from azure.ai.ml import MLClient, Input, automl
from azure.ai.ml.constants import AssetTypes
from azure.identity import DefaultAzureCredential


def main():
    client = MLClient(DefaultAzureCredential(), os.environ["AZURE_SUBSCRIPTION_ID"],
                      os.environ["AZURE_RESOURCE_GROUP"], os.environ["AZURE_ML_WORKSPACE"])
    job = automl.classification(
        compute=os.environ["AZURE_ML_COMPUTE"], experiment_name="globalmart-purchase-intent",
        training_data=Input(type=AssetTypes.MLTABLE, path="data/ml/train"),
        validation_data=Input(type=AssetTypes.MLTABLE, path="data/ml/validation"),
        test_data=Input(type=AssetTypes.MLTABLE, path="data/ml/test"),
        target_column_name="PurchaseIntent", primary_metric="AUC_weighted",
        enable_model_explainability=True)
    job.set_limits(timeout_minutes=15, trial_timeout_minutes=5, max_trials=3,
                   max_concurrent_trials=1, enable_early_termination=True)
    job.set_training(enable_stack_ensemble=False, enable_vote_ensemble=False, enable_model_explainability=True)
    submitted = client.jobs.create_or_update(job)
    print("Job name:", submitted.name)
    print("Studio URL:", submitted.studio_url)


if __name__ == "__main__":
    main()

