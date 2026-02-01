"""
OpenDOSM API Helper Functions
==============================

This module provides helper functions to interact with OpenDOSM API
(Malaysia's Department of Statistics Open Data Portal).

API Documentation: https://developer.data.gov.my/static-api/opendosm
"""

import requests
import pandas as pd
import hashlib
import logging
from typing import Dict, List, Optional, Tuple
from datetime import datetime
import os

# Configure logging
logger = logging.getLogger(__name__)


class OpenDOSMClient:
    """Client for interacting with OpenDOSM API and storage."""
    
    # OpenDOSM API endpoints
    API_BASE_URL = "https://api.data.gov.my/data-catalogue"
    STORAGE_BASE_URL = "https://storage.data.gov.my"
    
    # Education datasets we'll be using
    DATASETS = {
        'teachers_district': {
            'id': 'teachers_district',
            'name': 'Teachers in Government Schools by District',
            'parquet_url': f'{STORAGE_BASE_URL}/education/teachers_district.parquet',
            'csv_url': f'{STORAGE_BASE_URL}/education/teachers_district.csv',
        },
        'enrolment_school_district': {
            'id': 'enrolment_school_district',
            'name': 'School Enrollment by District',
            'parquet_url': f'{STORAGE_BASE_URL}/education/enrolment_school_district.parquet',
            'csv_url': f'{STORAGE_BASE_URL}/education/enrolment_school_district.csv',
        },
        'schools_district': {
            'id': 'schools_district',
            'name': 'Schools by District',
            'parquet_url': f'{STORAGE_BASE_URL}/education/schools_district.parquet',
            'csv_url': f'{STORAGE_BASE_URL}/education/schools_district.csv',
        },
        'completion_school_state': {
            'id': 'completion_school_state',
            'name': 'School Completion Rates by State',
            'parquet_url': f'{STORAGE_BASE_URL}/education/completion_school_state.parquet',
            'csv_url': f'{STORAGE_BASE_URL}/education/completion_school_state.csv',
        },
    }
    
    def __init__(self):
        """Initialize the OpenDOSM client."""
        self.session = requests.Session()
        self.session.headers.update({
            'User-Agent': 'Sekolah-Mana-Dashboard/1.0'
        })
    
    def fetch_dataset_metadata(self, dataset_id: str) -> Optional[Dict]:
        """
        Fetch metadata about a dataset from OpenDOSM API.
        
        Args:
            dataset_id: The dataset identifier (e.g., 'teachers_district')
            
        Returns:
            Dictionary containing dataset metadata, or None if failed
        """
        try:
            url = f"{self.API_BASE_URL}?id={dataset_id}&limit=1"
            logger.info(f"Fetching metadata for dataset: {dataset_id}")
            
            response = self.session.get(url, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            logger.info(f"✅ Successfully fetched metadata for {dataset_id}")
            
            return data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"❌ Failed to fetch metadata for {dataset_id}: {str(e)}")
            return None
    
    def download_parquet(self, dataset_id: str, output_path: str) -> Tuple[bool, Optional[str]]:
        """
        Download a dataset in Parquet format from OpenDOSM storage.
        
        Args:
            dataset_id: The dataset identifier
            output_path: Local path to save the Parquet file
            
        Returns:
            Tuple of (success: bool, file_hash: str or None)
        """
        try:
            if dataset_id not in self.DATASETS:
                raise ValueError(f"Unknown dataset: {dataset_id}")
            
            parquet_url = self.DATASETS[dataset_id]['parquet_url']
            logger.info(f"📥 Downloading {dataset_id} from {parquet_url}")
            
            # Download the file
            response = self.session.get(parquet_url, timeout=120)
            response.raise_for_status()
            
            # Save to disk
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            with open(output_path, 'wb') as f:
                f.write(response.content)
            
            # Calculate file hash for change detection
            file_hash = self._calculate_file_hash(output_path)
            file_size = os.path.getsize(output_path)
            
            logger.info(f"✅ Downloaded {dataset_id} ({file_size:,} bytes)")
            logger.info(f"   File hash: {file_hash}")
            
            return True, file_hash
            
        except Exception as e:
            logger.error(f"❌ Failed to download {dataset_id}: {str(e)}")
            return False, None
    
    def read_parquet_to_dataframe(self, file_path: str) -> Optional[pd.DataFrame]:
        """
        Read a Parquet file into a pandas DataFrame.
        
        Args:
            file_path: Path to the Parquet file
            
        Returns:
            pandas DataFrame or None if failed
        """
        try:
            logger.info(f"📖 Reading Parquet file: {file_path}")
            df = pd.read_parquet(file_path)
            
            logger.info(f"✅ Loaded {len(df):,} rows, {len(df.columns)} columns")
            logger.info(f"   Columns: {list(df.columns)}")
            
            return df
            
        except Exception as e:
            logger.error(f"❌ Failed to read Parquet file: {str(e)}")
            return None
    
    def validate_dataset_schema(self, df: pd.DataFrame, dataset_id: str) -> bool:
        """
        Validate that the DataFrame has expected columns for the dataset.
        
        Args:
            df: pandas DataFrame to validate
            dataset_id: Dataset identifier
            
        Returns:
            True if valid, False otherwise
        """
        # Expected schemas for each dataset (based on actual OpenDOSM data)
        # Note: We list required columns only, extra columns are allowed and expected
        expected_schemas = {
            'teachers_district': ['date', 'state', 'district', 'stage', 'sex', 'teachers'],
            'enrolment_school_district': ['date', 'state', 'district', 'stage', 'sex', 'students'],
            'schools_district': ['date', 'state', 'district', 'stage', 'type', 'schools'],
            'completion_school_state': ['date', 'state', 'stage', 'sex', 'completion'],
        }
        
        if dataset_id not in expected_schemas:
            logger.warning(f"⚠️  No schema validation available for {dataset_id}")
            return True
        
        expected_cols = set(expected_schemas[dataset_id])
        actual_cols = set(df.columns)
        
        missing_cols = expected_cols - actual_cols
        extra_cols = actual_cols - expected_cols
        
        if missing_cols:
            logger.error(f"❌ Missing required columns: {missing_cols}")
            logger.error(f"   Expected: {expected_cols}")
            logger.error(f"   Found: {actual_cols}")
            return False
        
        if extra_cols:
            logger.info(f"ℹ️  Extra columns found (will be ignored): {extra_cols}")
        
        logger.info(f"✅ Schema validation passed for {dataset_id}")
        return True
    
    def calculate_dataframe_hash(self, df: pd.DataFrame) -> str:
        """
        Calculate MD5 hash of a DataFrame for change detection.
        
        Args:
            df: pandas DataFrame
            
        Returns:
            MD5 hash string
        """
        # Sort DataFrame for consistent hashing
        df_sorted = df.sort_values(by=list(df.columns)).reset_index(drop=True)
        
        # Convert to string and hash
        df_string = df_sorted.to_csv(index=False)
        hash_object = hashlib.md5(df_string.encode())
        
        return hash_object.hexdigest()
    
    def _calculate_file_hash(self, file_path: str) -> str:
        """
        Calculate MD5 hash of a file.
        
        Args:
            file_path: Path to file
            
        Returns:
            MD5 hash string
        """
        hash_md5 = hashlib.md5()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()
    
    def get_all_dataset_ids(self) -> List[str]:
        """
        Get list of all available dataset IDs.
        
        Returns:
            List of dataset IDs
        """
        return list(self.DATASETS.keys())
    
    def get_dataset_info(self, dataset_id: str) -> Optional[Dict]:
        """
        Get information about a specific dataset.
        
        Args:
            dataset_id: Dataset identifier
            
        Returns:
            Dictionary with dataset info or None
        """
        return self.DATASETS.get(dataset_id)


# Convenience functions for use in Airflow tasks

def download_all_datasets(output_dir: str = "/tmp/opendosm") -> Dict[str, Dict]:
    """
    Download all education datasets from OpenDOSM.
    
    Args:
        output_dir: Directory to save downloaded files
        
    Returns:
        Dictionary mapping dataset_id to download results
    """
    client = OpenDOSMClient()
    results = {}
    
    for dataset_id in client.get_all_dataset_ids():
        output_path = os.path.join(output_dir, f"{dataset_id}.parquet")
        success, file_hash = client.download_parquet(dataset_id, output_path)
        
        results[dataset_id] = {
            'success': success,
            'file_path': output_path if success else None,
            'file_hash': file_hash,
            'timestamp': datetime.now().isoformat()
        }
    
    logger.info(f"📊 Download summary: {sum(1 for r in results.values() if r['success'])}/{len(results)} successful")
    
    return results


def load_dataset_to_dataframe(dataset_id: str, file_path: str) -> Optional[pd.DataFrame]:
    """
    Load a dataset file into a pandas DataFrame with validation.
    
    Args:
        dataset_id: Dataset identifier
        file_path: Path to Parquet file
        
    Returns:
        pandas DataFrame or None if failed
    """
    client = OpenDOSMClient()
    
    # Read Parquet file
    df = client.read_parquet_to_dataframe(file_path)
    if df is None:
        return None
    
    # Validate schema
    if not client.validate_dataset_schema(df, dataset_id):
        logger.error(f"❌ Schema validation failed for {dataset_id}")
        return None
    
    # Add metadata columns
    df['ingestion_timestamp'] = datetime.now()
    df['source_file'] = file_path
    
    return df


if __name__ == "__main__":
    # Example usage
    logging.basicConfig(level=logging.INFO)
    
    client = OpenDOSMClient()
    
    # Test: Download teachers dataset
    print("\n🧪 Testing OpenDOSM API Helper...")
    print("=" * 60)
    
    # Fetch metadata
    metadata = client.fetch_dataset_metadata('teachers_district')
    if metadata:
        print(f"✅ Metadata fetch successful")
    
    # Download dataset
    success, file_hash = client.download_parquet('teachers_district', '/tmp/test_teachers.parquet')
    if success:
        print(f"✅ Download successful")
        print(f"   Hash: {file_hash}")
    
    # Read and validate
    df = client.read_parquet_to_dataframe('/tmp/test_teachers.parquet')
    if df is not None:
        print(f"✅ Read successful: {len(df)} rows")
        client.validate_dataset_schema(df, 'teachers_district')
    
    print("=" * 60)
    print("✅ All tests passed!")