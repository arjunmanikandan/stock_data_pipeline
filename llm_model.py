from google import genai
from google.genai import types
from dotenv import load_dotenv
from pathlib import Path
import os

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(dotenv_path=BASE_DIR / 'config.env')


def generate_llm_response(yaml_output, prompt):
    try:
        client = genai.Client(api_key=os.getenv("GEMINI_API_KEY"))

        response = client.models.generate_content(
            model=os.getenv("MODEL_NAME"),
            config=types.GenerateContentConfig(
            temperature=float(os.getenv("TEMPERATURE")),           # Controls randomness (0.0 to 2.0)
            max_output_tokens=int(os.getenv("MAX_OUTPUT_TOKENS")),  #limits the length of the response
            top_p=float((os.getenv("TOP_P_PARAMETER"))),  # Controls diversity (0.0 to 1.0)
            top_k=int(os.getenv("TOP_K_PARAMETER"))  # Limits the number of highest probability tokens to consider
        ),
            contents=f"""
            {prompt}
            financial data : {yaml_output} 
        """
        )
    except Exception as e:
        print(f"Error generating LLM response: {e}")
        return None
    
    finally:
            print("LLM response generation completed.")

    return response.text
