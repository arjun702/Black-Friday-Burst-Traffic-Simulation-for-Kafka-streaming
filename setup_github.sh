#!/bin/bash

# Script to initialize git repository and prepare for GitHub upload

echo "🚀 Setting up Git repository for GitHub..."

# Initialize git repository
echo "📦 Initializing git repository..."
git init

# Add all files (respecting .gitignore)
echo "📝 Staging files..."
git add .

# Create initial commit
echo "💾 Creating initial commit..."
git commit -m "Initial commit: Black Friday Burst Traffic Simulation

- Kafka burst traffic simulation
- Autoscaling consumers solution
- Kafka retention buffers configuration
- Spark backpressure handling
- Comprehensive documentation"

echo ""
echo "✅ Git repository initialized and committed!"
echo ""
echo "📋 Next steps to upload to GitHub:"
echo ""
echo "1. Create a new repository on GitHub:"
echo "   - Go to https://github.com/new"
echo "   - Repository name: black-friday-kafka-simulation (or your choice)"
echo "   - Description: Data engineering project simulating Black Friday burst traffic with Kafka"
echo "   - Choose Public or Private"
echo "   - DO NOT initialize with README, .gitignore, or license (we already have these)"
echo "   - Click 'Create repository'"
echo ""
echo "2. After creating the repository, run these commands:"
echo ""
echo "   git remote add origin https://github.com/YOUR_USERNAME/YOUR_REPO_NAME.git"
echo "   git branch -M main"
echo "   git push -u origin main"
echo ""
echo "   (Replace YOUR_USERNAME and YOUR_REPO_NAME with your actual GitHub username and repo name)"
echo ""
echo "3. Alternative: If you prefer SSH:"
echo ""
echo "   git remote add origin git@github.com:YOUR_USERNAME/YOUR_REPO_NAME.git"
echo "   git branch -M main"
echo "   git push -u origin main"
echo ""

