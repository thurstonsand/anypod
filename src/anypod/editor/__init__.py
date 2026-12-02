"""anypod's transcript editor: a model that fixes name spellings and names speakers.

Once per transcribed episode, with nobody waiting, the editor reads the whole
transcript and corrects it through two tools of its own, ``fix_spelling``
and ``name_speaker``. ``prompt`` holds every word the model reads, ``agent``
runs one edit, ``models`` reaches the providers, and ``queue`` edits one
episode at a time in the background. Nothing of it is on MCP or REST.
"""
