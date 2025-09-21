#!/usr/bin/env python3
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import classification_report
import joblib
import argparse
import numpy as np

def featurize(df):
    # very simple features
    df['g_abs'] = df['G'].abs()
    df['rpm_per_speed'] = df.apply(lambda r: (r['RPM1'] / (r['Speed']+1)) if pd.notnull(r['RPM1']) else 0, axis=1)
    # target: mark 'aggressive' if rpm high and g high and speed change > threshold
    # Here we create a synthetic target as example (in real life label manually)
    df['agg_label'] = ((df['G'].abs() > 2.0) | (df['rpm_per_speed'] > 100)).astype(int)
    return df, ['g_abs','rpm_per_speed']

def main(csv_file, model_out):
    df = pd.read_csv(csv_file)
    df = df.rename(columns=lambda c: c.strip())
    df = df.fillna(0)
    df, feature_cols = featurize(df)
    X = df[feature_cols]
    y = df['agg_label']
    X_train, X_test, y_train, y_test = train_test_split(X,y, test_size=0.2, random_state=42)
    clf = RandomForestClassifier(n_estimators=100, random_state=42)
    clf.fit(X_train, y_train)
    preds = clf.predict(X_test)
    print(classification_report(y_test, preds))
    joblib.dump(clf, model_out)
    print("Saved model to", model_out)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", required=True)
    parser.add_argument("--out", default="model.joblib")
    args = parser.parse_args()
    main(args.csv, args.out)
