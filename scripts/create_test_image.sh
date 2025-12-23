#!/bin/bash
# Script to create a test image for OCR testing

# Check if ImageMagick is installed
if ! command -v convert &> /dev/null; then
    echo "ImageMagick not found. Installing..."
    sudo apt-get update
    sudo apt-get install -y imagemagick
fi

# Create test directory
mkdir -p tests/fixtures

# Create sample invoice image
convert -size 800x600 xc:white \
  -font Arial -pointsize 24 \
  -fill black \
  -draw "text 50,50 'INVOICE'" \
  -draw "text 50,100 'Invoice Number: INV-2024-001'" \
  -draw "text 50,150 'Date: 2024-01-15'" \
  -draw "text 50,200 'Vendor: Acme Corporation'" \
  -draw "text 50,250 'Total Amount: \$1,234.56'" \
  -draw "text 50,300 'Email: billing@acme.com'" \
  -draw "text 50,350 'Phone: (555) 123-4567'" \
  -draw "text 50,400 'Address: 123 Main St, City, State 12345'" \
  tests/fixtures/test_invoice.png

echo "Test image created at tests/fixtures/test_invoice.png"

