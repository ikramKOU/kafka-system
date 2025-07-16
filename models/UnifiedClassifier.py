import joblib
import tensorflow as tf
from tensorflow.keras.models import load_model
import numpy as np
import joblib

class UnifiedClassifier:

    def __init__(self,lstm_model_path,cnn_model_path,tree_classifier_path,cnn_scaler_path,lsm_scaler_path):
        self.lstm_model = load_model(lstm_model_path)
        self.cnn_model = load_model(cnn_model_path)
        self.tree_classifier = joblib.load(tree_classifier_path)
        self.cnn_scaler = joblib.load(cnn_scaler_path)
        self.lsm_scaler = joblib.load(lsm_scaler_path)


    def predict(self,X):

        X = X.ffill()

        X = X.drop(['Unnamed: 0','sensor_15','sensor_37','machine_status'],axis=1)

        X["sensor_50_51"] = X.loc[:,["sensor_50","sensor_51"]].mean(axis=1)

        X = X.drop(["sensor_50","sensor_51"],axis=1)

        lstm_sensors = X.loc[:,['sensor_00','sensor_01','sensor_02','sensor_03','sensor_04','sensor_06','sensor_07','sensor_08','sensor_09','sensor_10','sensor_11','sensor_12']]

        X = self.cnn_scaler.transform(X)

        cnn_input = X
        cnn_input = np.expand_dims(cnn_input,axis=0)

        lstm_input = self.lsm_scaler.transform(lstm_sensors)
        lstm_input = np.expand_dims(lstm_input,axis=0)

        lstm_output = self.lstm_model.predict(lstm_input,verbose = 0)
        cnn_output = self.cnn_model.predict(cnn_input,verbose = 0)

        tree_classifier_input = np.hstack((lstm_output,cnn_output))

        tree_classifier_output = self.tree_classifier.predict(tree_classifier_input)

        return {'final_prediction':tree_classifier_output,'lstm_prediction':(lstm_output > 0.5).astype(int),'cnn_prediction':(cnn_output > 0.5).astype(int)} 