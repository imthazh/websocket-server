#!/bin/bash

# Deployment script for Thazh Social WebSocket Server
# Usage: ./deploy.sh

set -e

echo "🚀 Deploying Thazh Social WebSocket Server..."

# Check if .env exists
if [ ! -f .env ]; then
    echo "❌ Error: .env file not found!"
    echo "Please create .env file from .env.example"
    exit 1
fi

# Check if git is initialized
if [ ! -d .git ]; then
    echo "📦 Initializing git repository..."
    git init
    git add .
    git commit -m "Initial commit - WebSocket server"
else
    echo "📦 Git repository already initialized"
fi

# Check for uncommitted changes
if [[ -n $(git status -s) ]]; then
    echo "📝 Committing changes..."
    git add .
    read -p "Enter commit message: " commit_msg
    git commit -m "$commit_msg"
else
    echo "✅ No changes to commit"
fi

# Check if remote exists
if ! git remote | grep -q origin; then
    echo "🔗 Adding git remote..."
    read -p "Enter your GitHub repository URL: " repo_url
    git remote add origin "$repo_url"
fi

# Push to GitHub
echo "⬆️  Pushing to GitHub..."
git push -u origin main || git push origin main

echo ""
echo "✅ Deployment preparation complete!"
echo ""
echo "📋 Next steps:"
echo "1. Go to https://render.com and sign in"
echo "2. Click 'New +' → 'Web Service'"
echo "3. Connect your GitHub repository"
echo "4. Configure the service:"
echo "   - Name: thazh-social-websocket"
echo "   - Region: Singapore"
echo "   - Build Command: npm install"
echo "   - Start Command: npm start"
echo "5. Add environment variables from your .env file"
echo "6. Click 'Create Web Service'"
echo ""
echo "🎉 Done! Your WebSocket server will be deployed in a few minutes."