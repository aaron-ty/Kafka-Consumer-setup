---

# Kafka Consumer Middleware Setup

This middleware ensures that the Kafka consumer is initialized and runs whenever your backend module starts up. It acts as the backbone of your event-driven architecture, enabling modules to handle Kafka messages efficiently. To learn how to integrate this middleware into your modules, refer to the [`usage.md`](./usage.md) file.

---

# JWT Authorization Middleware

This README explains how to implement middleware that verifies JWT tokens in API requests by comparing them against entries in a `data.json` file. The middleware ensures:
- JWT tokens are extracted from the `Authorization` header in the format `Bearer <JWT>`.
- The tokens are validated against a `data.json` file.
- Requests are allowed only if the JWT exists in `data.json` and the `module` field is set to `true`.

---

## Table of Contents
- [Kafka Settings](#kafka-settings)
- [Requirements](#requirements)
- [Implementation in Python (Django)](#implementation-in-python-django)
  - [Adding Middleware in Django](#adding-middleware-in-django)
- [Implementation in Node.js (Express.js)](#implementation-in-nodejs-expressjs)
  - [Adding Middleware in Express.js](#adding-middleware-in-expressjs)
- [Testing the Middleware](#testing-the-middleware)
- [Notes](#notes)

---

## Kafka Settings

To configure Kafka:
1. Modify `middleware.py` as detailed in [Adding Middleware in Django](#adding-middleware-in-django).
2. Update to run Kafka in a separate thread you will have to run the file main.py in the file with the kafka data:
   - Use `main.py` to start Kafka in Docker.

Example changes:
```python
# Add Kafka-specific modifications in manage.py if needed
```

---

## Requirements

### `data.json` Structure
Create a `data.json` file to store JWTs and permissions. Example:
```json
[
    {
        "unique_code": "48786209-7ea0-4247-93a3-b70e0dd7619e",
        "JWT": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.ey...............pY-9tjKneKY",
        "module": false
    },
    {
        "unique_code": "509c2931-49ef-4c99-a275-94cb3bc02409",
        "JWT": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ0b2tlbl9.......XybrvSU",
        "module": true
    }
]
```

---

## Implementation in Python (Django)

### Adding Middleware in Django

1. **Create Middleware File**:
   - Create `middleware.py` in your Django app.
   - Add the following code:
     ```python
     import json
     import os
     from django.http import JsonResponse

     class JWTAuthorizationMiddleware:
         def __init__(self, get_response):
             self.get_response = get_response
             self.data_file = os.path.join(os.path.dirname(__file__), 'data.json')

         def __call__(self, request):
             auth_header = request.headers.get('Authorization', '')
             if auth_header.startswith('Bearer '):
                 jwt_token = auth_header.split(' ')[1]
                 if not self.verify_jwt(jwt_token):
                     return JsonResponse({'error': 'Unauthorized'}, status=401)
             return self.get_response(request)

         def verify_jwt(self, jwt_token):
             try:
                 with open(self.data_file, 'r') as f:
                     data = json.load(f)
             except Exception as e:
                 print(f"Error loading data.json: {e}")
                 return False

             for entry in data:
                 if entry.get("JWT") == jwt_token:
                     return entry.get("module", False)
             return False
     ```

2. **Register Middleware in `settings.py`**:
   Add the middleware to the `MIDDLEWARE` list:
   ```python
   MIDDLEWARE = [
       ...,
       'your_app.middleware.JWTAuthorizationMiddleware',
   ]
   ```

3. **Test the Middleware**:
   Send API requests with a `Bearer <JWT>` token in the `Authorization` header.

---

## Implementation in Node.js (Express.js)

### Adding Middleware in Express.js

1. **Install Dependencies**:
   Ensure Node.js and npm are installed. Install Express:
   ```bash
   npm install express
   ```

2. **Create Middleware**:
   Save the following code in `jwtMiddleware.js`:
   ```javascript
   const fs = require('fs');
   const path = require('path');

   const jwtMiddleware = (req, res, next) => {
       const authHeader = req.headers['authorization'];
       if (!authHeader || !authHeader.startsWith('Bearer ')) {
           return res.status(401).json({ error: 'Unauthorized' });
       }

       const token = authHeader.split(' ')[1];
       const dataFilePath = path.join(__dirname, 'data.json');

       fs.readFile(dataFilePath, 'utf8', (err, data) => {
           if (err) {
               console.error('Error reading data.json:', err);
               return res.status(500).json({ error: 'Internal Server Error' });
           }

           const jsonData = JSON.parse(data);
           const matchingEntry = jsonData.find(entry => entry.JWT === token);

           if (!matchingEntry || !matchingEntry.module) {
               return res.status(401).json({ error: 'Unauthorized' });
           }

           next();
       });
   };

   module.exports = jwtMiddleware;
   ```

3. **Integrate Middleware**:
   Use the middleware in your server file:
   ```javascript
   const express = require('express');
   const jwtMiddleware = require('./jwtMiddleware');

   const app = express();
   app.use(jwtMiddleware);

   app.get('/your-endpoint', (req, res) => {
       res.send('Request authorized!');
   });

   app.listen(3000, () => {
       console.log('Server running on port 3000');
   });
   ```

4. **Test the Middleware**:
   Use tools like Postman or `curl` to test API requests.

---

## Testing the Middleware

### Python (Django)
Test with a `Bearer <JWT>` token:
```bash
curl -H "Authorization: Bearer <your-jwt>" http://localhost:8000/your-url/
```

### Node.js (Express.js)
Send requests to the Express endpoint:
```bash
curl -H "Authorization: Bearer <your-jwt>" http://localhost:3000/your-endpoint
```

---

## Notes

- Replace `/path/to/your/data.json` with the actual path to your JSON file.
- Secure the `data.json` file to prevent unauthorized access.
- Always use HTTPS in production environments.
- For advanced JWT validation (e.g., expiration), consider libraries like `PyJWT` (Python) or `jsonwebtoken` (Node.js).

### Unauthorized Response:
```json
{
    "error": "Unauthorized"
}
```