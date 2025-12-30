#!/bin/bash

echo "Installing Python dependencies..."
echo ""

# Check if virtual environment exists
if [ ! -d "venv" ]; then
    echo "Creating virtual environment..."
    python3 -m venv venv
fi

# Activate virtual environment
echo "Activating virtual environment..."
source venv/bin/activate

# Install dependencies
echo "Installing packages from requirements.txt..."
pip install -r requirements.txt

echo ""
echo "✅ Dependencies installed successfully!"
echo ""
echo "To use the virtual environment in the future, run:"
echo "  source venv/bin/activate"
echo ""
echo "To deactivate, run:"
echo "  deactivate"

